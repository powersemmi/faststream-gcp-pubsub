"""A subscription the subscriber can no longer read ends the app it runs in."""

import asyncio
import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import anyio
import pytest
from faststream import FastStream
from google.api_core.exceptions import NotFound, PermissionDenied

from faststream_gcp_pubsub import PubSub, PubSubBroker
from faststream_gcp_pubsub.connection import PubSubConnection
from faststream_gcp_pubsub.testing import (
    InMemoryConnection,
    InMemoryService,
    RawReceivedMessage,
)

from .basic import SETTINGS
from .conftest import Admin

TIMEOUT = 10.0


class _Revocable:
    """The in-memory service, with access to the subscription ``forbidden`` revoked on demand.

    The stream of ``forbidden`` opens normally and is refused with ``PermissionDenied`` once
    ``revoke`` is set, the way the service ends an open stream when access is removed.
    """

    def __init__(self) -> None:
        self.service = InMemoryService()
        self.connection = InMemoryConnection(self.service)
        self.revoke = asyncio.Event()
        serve = self.connection.subscriber.streaming_pull

        async def streaming_pull(requests: Any, metadata: Any) -> Any:
            if metadata[0][1].endswith("/forbidden"):
                await self.revoke.wait()
                msg = "User not authorized to perform this action."
                raise PermissionDenied(msg)
            return await serve(requests, metadata)

        self.connection.subscriber.streaming_pull = streaming_pull  # type: ignore[method-assign]

    def deliver(self, subscription: str, data: bytes) -> None:
        received = RawReceivedMessage(ack_id=data.decode())
        received.message.data = data
        received.message.message_id = self.service.next_message_id()
        self.service.backlog[f"projects/p/subscriptions/{subscription}"].put_nowait(
            received
        )


@pytest.fixture()
def revocable(monkeypatch: pytest.MonkeyPatch) -> _Revocable:
    service = _Revocable()
    monkeypatch.setattr(PubSubConnection, "open", lambda options: service.connection)
    return service


def _critical(logger: MagicMock, subscription: str) -> list[tuple[str, Any]]:
    return [
        (text, call.kwargs.get("extra"))
        for call in logger.log.call_args_list
        for level, text in (call.args[:2],)
        if level == logging.CRITICAL and f"Subscription {subscription} stopped" in text
    ]


@pytest.mark.asyncio()
@pytest.mark.parametrize("max_workers", (1, 2))
async def test_revoked_access_ends_the_app_after_the_others_settle(
    revocable: _Revocable, max_workers: int
) -> None:
    logger = MagicMock()
    broker = PubSubBroker(project_id="p", logger=logger)
    app = FastStream(broker)
    finished: list[bytes] = []

    @broker.subscriber("forbidden", max_workers=max_workers)
    async def denied(body: bytes) -> None: ...

    @broker.subscriber("working")
    async def work(body: bytes) -> None:
        revocable.revoke.set()
        # still in work when the app starts to exit; the shutdown waits for it
        await asyncio.sleep(0.2)
        finished.append(body)

    revocable.deliver("working", b"job")

    with pytest.raises(PermissionDenied):
        await asyncio.wait_for(app.run(), TIMEOUT)

    assert finished == [b"job"]
    ((text, extra),) = _critical(logger, "forbidden")
    assert "PermissionDenied" in text
    assert extra["subscription"] == "forbidden"


@pytest.mark.asyncio()
async def test_without_an_app_the_subscriber_stops_and_the_others_go_on(
    revocable: _Revocable,
) -> None:
    logger = MagicMock()
    broker = PubSubBroker(project_id="p", logger=logger)
    handled = asyncio.Event()

    denied = broker.subscriber("forbidden")

    @denied
    async def handle_denied(body: bytes) -> None: ...

    @broker.subscriber("working")
    async def work(body: bytes) -> None:
        handled.set()

    async with broker:
        await broker.start()
        revocable.revoke.set()
        with anyio.fail_after(TIMEOUT):
            while denied.running:  # ruff: ignore[async-busy-wait]
                await asyncio.sleep(0.01)

        revocable.deliver("working", b"job")
        await asyncio.wait_for(handled.wait(), TIMEOUT)

    assert len(_critical(logger, "forbidden")) == 1


SERVICE = """
import asyncio

from faststream import FastStream
from faststream_gcp_pubsub import PubSubBroker

broker = PubSubBroker(project_id={project!r}, emulator_host={host!r})
app = FastStream(broker)


@broker.subscriber({subscription!r}, topic={subscription!r})
async def handle(body: bytes) -> None: ...


if __name__ == "__main__":
    asyncio.run(app.run())
"""


@pytest.mark.gcp()
@pytest.mark.asyncio()
async def test_a_missing_subscription_ends_the_app(queue: str) -> None:
    broker = PubSubBroker(
        project_id=SETTINGS.project_id, emulator_host=SETTINGS.emulator_host
    )
    app = FastStream(broker)

    @broker.subscriber(queue, topic=queue)
    async def handle(body: bytes) -> None: ...

    with pytest.raises(NotFound):
        await asyncio.wait_for(app.run(), TIMEOUT)


@pytest.mark.gcp()
@pytest.mark.asyncio()
async def test_a_deleted_subscription_ends_the_app_after_the_others_settle(
    queue: str, admin: Admin
) -> None:
    broker = PubSubBroker(
        project_id=SETTINGS.project_id, emulator_host=SETTINGS.emulator_host
    )
    app = FastStream(broker)
    lost, working = f"{queue}-lost", f"{queue}-working"
    started, in_work = asyncio.Event(), asyncio.Event()
    finished: list[bytes] = []

    @broker.subscriber(PubSub(lost, declare=True))
    async def handle_lost(body: bytes) -> None: ...

    @broker.subscriber(PubSub(working, declare=True))
    async def work(body: bytes) -> None:
        in_work.set()
        await asyncio.sleep(0.5)
        finished.append(body)

    app.after_startup(started.set)
    run = asyncio.create_task(app.run())
    await asyncio.wait_for(started.wait(), TIMEOUT)
    await broker.publish(b"job", working)
    await asyncio.wait_for(in_work.wait(), TIMEOUT)
    await admin.subscriber.delete_subscription(subscription=admin.subscription_path(lost))

    with pytest.raises(NotFound):
        await asyncio.wait_for(run, TIMEOUT)

    assert finished == [b"job"]
    # the handled message was acknowledged on the way out, so it is not delivered again
    response = await admin.subscriber.pull(
        subscription=admin.subscription_path(working),
        max_messages=10,
        return_immediately=True,
    )
    assert list(response.received_messages) == []


@pytest.mark.gcp()
@pytest.mark.parametrize(
    "command",
    (
        pytest.param(["-m", "faststream", "run", "service:app"], id="faststream run"),
        pytest.param(["service.py"], id="app.run()"),
    ),
)
def test_the_process_exits_with_a_failure(
    queue: str, tmp_path: Path, command: Sequence[str]
) -> None:
    (tmp_path / "service.py").write_text(
        SERVICE.format(
            project=SETTINGS.project_id,
            host=SETTINGS.emulator_host,
            subscription=queue,
        )
    )

    # the subprocess's own timeout bounds the run
    done = subprocess.run(
        [sys.executable, *command],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=TIMEOUT * 2,
        check=False,
    )

    assert done.returncode != 0
    assert f"Subscription {queue} stopped: NotFound" in done.stdout + done.stderr
