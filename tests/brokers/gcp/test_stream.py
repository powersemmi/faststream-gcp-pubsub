import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

import pytest
from google.api_core.exceptions import NotFound, ServiceUnavailable
from google.pubsub_v1.types import ReceivedMessage, StreamingPullResponse

from faststream_gcp_pubsub.subscriber.settler import FlowControl, Settler
from faststream_gcp_pubsub.subscriber.stream import StreamingPull

# a response of one delivery per string, or of several per list
Outcome = Exception | Sequence[str | Sequence[str]]


class _Call:
    """A stream that sends the given responses and stays open until it is cancelled."""

    def __init__(self, outcome: Outcome) -> None:
        self._outcome = outcome
        self._cancelled = asyncio.Event()
        self.read = 0

    def cancel(self) -> None:
        self._cancelled.set()

    async def __aiter__(self) -> AsyncIterator[Any]:
        if isinstance(self._outcome, Exception):
            raise self._outcome
        for ack_ids in self._outcome:
            self.read += 1
            yield StreamingPullResponse(
                received_messages=[
                    ReceivedMessage(ack_id=ack_id)
                    for ack_id in ([ack_ids] if isinstance(ack_ids, str) else ack_ids)
                ]
            )
        await self._cancelled.wait()
        raise asyncio.CancelledError


class _Client:
    """A subscriber client whose streams end the way the given outcomes say."""

    def __init__(self, *outcomes: Outcome) -> None:
        self._outcomes = list(outcomes)
        self.calls: list[_Call] = []

    @property
    def opened(self) -> int:
        return len(self.calls)

    async def streaming_pull(self, requests: Any, metadata: Any) -> _Call:
        self.calls.append(_Call(self._outcomes.pop(0)))
        return self.calls[-1]


async def _noop(*args: Any) -> None: ...


def _stream(client: _Client, settler: Settler | None = None) -> StreamingPull:
    if settler is None:
        settler = Settler(
            flow=FlowControl(), send_ack=_noop, extend=_noop, log=lambda *a: None
        )
    return StreamingPull(client, "projects/p/subscriptions/s", settler, lambda *a: None)  # type: ignore[arg-type]


class _Extends:
    """Records the deadline requests a settler sends."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[str], int]] = []

    async def __call__(self, ids: Sequence[str], seconds: int) -> None:
        self.calls.append((list(ids), seconds))


def _settler(extend: _Extends, **flow: Any) -> Settler:
    return Settler(
        flow=FlowControl(**flow), send_ack=_noop, extend=extend, log=lambda *a: None
    )


async def _until(condition: Callable[[], bool]) -> None:
    async def poll() -> None:
        while not condition():  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), 1)


@pytest.mark.asyncio()
async def test_a_lease_dropped_at_max_lease_is_logged_once() -> None:
    logged: list[tuple[int, str]] = []
    settler = Settler(
        flow=FlowControl(max_lease=0),
        send_ack=_noop,
        extend=_noop,
        log=lambda message, level: logged.append((level, message)),
    )
    settler.hold(("a", "b"))

    await settler.extend_leases()
    await settler.extend_leases()

    assert [level for level, _ in logged] == [logging.WARNING]
    assert "2 leases held past max_lease" in logged[0][1]


@pytest.mark.asyncio()
async def test_a_retryable_error_reopens_the_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("faststream_gcp_pubsub.subscriber.stream.MAX_BACKOFF", 0)
    client = _Client(ServiceUnavailable("down"), ["a", "b"])
    stream = _stream(client)

    received = []
    async for message in stream:
        received.append(message.ack_id)
        if len(received) == 2:
            stream.stop()

    assert received == ["a", "b"]
    assert client.opened == 2


@pytest.mark.asyncio()
async def test_a_terminal_error_ends_the_stream() -> None:
    client = _Client(NotFound("no subscription"))

    with pytest.raises(NotFound):
        async for _ in _stream(client):
            pass

    assert client.opened == 1


@pytest.mark.asyncio()
@pytest.mark.parametrize(
    "responses",
    (
        pytest.param([["a", "b", "c"]], id="one response"),
        pytest.param(["a", "b", "c"], id="a response each"),
    ),
)
async def test_every_delivery_is_leased_on_arrival(responses: list[Any]) -> None:
    extends = _Extends()
    settler = _settler(extends)
    stream = _stream(_Client(responses), settler)
    messages = aiter(stream)

    first = await anext(messages)
    # the handler holds the first delivery; the other two wait for it
    await _until(lambda: settler.leased == 3)
    await settler.extend_leases()

    assert first.ack_id == "a"
    assert extends.calls == [(["a", "b", "c"], 60)]
    stream.stop()


@pytest.mark.asyncio()
async def test_the_stream_is_not_read_while_max_messages_are_held() -> None:
    settler = _settler(_Extends(), max_messages=2)
    client = _Client([["a", "b"], "c"])
    stream = _stream(client, settler)
    messages = aiter(stream)

    first = await anext(messages)
    await asyncio.sleep(0.05)
    assert client.calls[0].read == 1
    assert settler.leased == 2

    await settler.ack(first)
    await _until(lambda: client.calls[0].read == 2)
    assert settler.leased == 2
    assert [(await anext(messages)).ack_id for _ in range(2)] == ["b", "c"]
    stream.stop()


@pytest.mark.asyncio()
async def test_stop_returns_the_deliveries_not_handed_over() -> None:
    extends = _Extends()
    settler = _settler(extends)
    stream = _stream(_Client([["a", "b", "c"]]), settler)
    messages = aiter(stream)

    first = await anext(messages)
    await _until(lambda: settler.leased == 3)
    stream.stop()
    await settler.flush()

    # the handed-over delivery stays with its handler; the rest go back at once
    assert first.ack_id == "a"
    assert settler.leased == 1
    assert extends.calls == [(["b", "c"], 0)]
    assert await anext(messages, None) is None
