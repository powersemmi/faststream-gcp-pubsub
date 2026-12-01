import asyncio
import logging
from collections import deque
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from google.api_core import exceptions
from google.pubsub_v1.types import StreamingPullRequest, StreamingPullResponse

if TYPE_CHECKING:
    from google.pubsub_v1 import SubscriberAsyncClient

    from .settler import Log, Settler

__all__ = ("StreamingPull",)

# The codes the official client reopens a stream on; any other code ends the subscriber.
RETRYABLE = (
    exceptions.Aborted,
    exceptions.DeadlineExceeded,
    exceptions.GatewayTimeout,
    exceptions.InternalServerError,
    exceptions.ResourceExhausted,
    exceptions.ServiceUnavailable,
    exceptions.Unknown,
)

# The service closes a stream it hears nothing on; an empty request keeps it open.
HEARTBEAT = 30.0
MAX_BACKOFF = 10.0


class StreamingPull:
    """Reads one subscription through a streaming pull, reopening the stream on transient errors.

    A reader task takes every response as it arrives and leases all its deliveries at once,
    so a delivery waiting for a free handler keeps its lease. The stream is not read further
    while the settler holds ``max_messages`` deliveries. Iteration yields raw
    ``ReceivedMessage`` protobufs in arrival order.
    """

    __slots__ = (
        "_attempt",
        "_buffer",
        "_call",
        "_client",
        "_client_id",
        "_error",
        "_finished",
        "_log",
        "_reader",
        "_ready",
        "_settler",
        "_stopped",
        "path",
    )

    def __init__(
        self,
        client: "SubscriberAsyncClient",
        path: str,
        settler: "Settler",
        log: "Log",
    ) -> None:
        self._client = client
        self.path = path
        self._settler = settler
        self._log = log
        # One id for every stream of this subscriber, so the service keeps ordered keys on it.
        self._client_id = uuid4().hex
        self._call: Any = None
        self._stopped = False
        # failed opens in a row; a delivered response resets it
        self._attempt = 0
        # leased deliveries not yet handed over, in arrival order
        self._buffer: deque[Any] = deque()
        # set when the buffer gains a delivery or the reader ends
        self._ready = asyncio.Event()
        self._reader: asyncio.Task[None] | None = None
        self._finished = False
        self._error: BaseException | None = None

    async def _requests(self) -> AsyncIterator[StreamingPullRequest]:
        flow = self._settler.flow
        yield StreamingPullRequest(
            subscription=self.path,
            stream_ack_deadline_seconds=flow.ack_deadline,
            max_outstanding_messages=flow.max_messages,
            max_outstanding_bytes=flow.max_bytes,
            client_id=self._client_id,
        )
        while True:
            await asyncio.sleep(HEARTBEAT)
            yield StreamingPullRequest()

    async def _read(self) -> None:
        """One stream, from open to its first error; every response is leased on arrival."""
        settler = self._settler
        self._call = await self._client.streaming_pull(
            requests=self._requests(),
            metadata=(("x-goog-request-params", f"subscription={self.path}"),),
        )
        async for response in self._call:
            self._attempt = 0
            raw = StreamingPullResponse.pb(response)
            if raw.HasField("subscription_properties"):
                settler.exactly_once = (
                    raw.subscription_properties.exactly_once_delivery_enabled
                )
            received = raw.received_messages
            if received:
                settler.hold(m.ack_id for m in received)
                self._buffer.extend(received)
                self._ready.set()
            await settler.room()

    async def _reopen(self) -> None:
        """Read stream after stream until stopped; a terminal error is raised."""
        while not self._stopped:
            try:
                await self._read()
            # the stream is reopened in this loop, so the handler belongs inside it
            except exceptions.GoogleAPICallError as e:  # ruff: ignore[try-except-in-loop]
                if self._stopped:
                    return
                if not isinstance(e, RETRYABLE):
                    raise
                self._attempt += 1
                delay = min(0.1 * 2**self._attempt, MAX_BACKOFF)
                self._log(
                    f"Streaming pull of {self.path} interrupted ({e!r}), reopening in {delay:.1f}s",
                    logging.WARNING,
                )
                await asyncio.sleep(delay)
            finally:
                self._call = None

    async def _run(self) -> None:
        """The reader task: reads until stopped, keeps a terminal error for the consumer."""
        try:
            await self._reopen()
        except asyncio.CancelledError:
            if not self._stopped:
                raise
        except Exception as e:
            # handed to the consumer, which raises it once the buffer is drained
            self._error = e
        finally:
            self._finished = True
            self._ready.set()

    async def __aiter__(self) -> AsyncIterator[Any]:
        if self._reader is None:
            self._reader = asyncio.create_task(self._run())
        buffer, ready = self._buffer, self._ready
        try:
            while True:
                if buffer:
                    yield buffer.popleft()
                    continue
                if self._finished:
                    if self._error is not None:
                        raise self._error
                    return
                ready.clear()
                await ready.wait()
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop reading and return the deliveries not handed over; one being handled stays."""
        self._stopped = True
        if self._call is not None:
            self._call.cancel()
        if self._reader is not None and not self._reader.done():
            self._reader.cancel()
        if self._buffer:
            self._settler.give_back(m.ack_id for m in self._buffer)
            self._buffer.clear()
        self._finished = True
        self._ready.set()
