import asyncio
import logging
from collections import defaultdict
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import anyio
import pytest
from faststream import AckPolicy
from faststream.exceptions import IncorrectState

from faststream_gcp_pubsub import (
    DeadLetterPolicy,
    FlowControl,
    PubSub,
    PubSubBroker,
    PubSubMessage,
    PubSubTopic,
    RetryPolicy,
)
from faststream_gcp_pubsub.message import PubSubRawMessage
from faststream_gcp_pubsub.subscriber.settler import Settler
from faststream_gcp_pubsub.testing import RawReceivedMessage, TestPubSubBroker
from tests.brokers.base.consume import BrokerRealConsumeTestcase

from .basic import PubSubTestcaseConfig
from .conftest import Admin


@pytest.mark.connected()
@pytest.mark.gcp()
@pytest.mark.asyncio()
class TestConsume(PubSubTestcaseConfig, BrokerRealConsumeTestcase):
    async def _drain(self, admin: Admin, subscription: str) -> list[Any]:
        response = await admin.subscriber.pull(
            subscription=admin.subscription_path(subscription),
            max_messages=10,
            return_immediately=True,
        )
        return list(response.received_messages)

    async def test_ack_is_sent_before_stop_returns(
        self, queue: str, admin: Admin, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(*self.get_subscriber_params(queue)[0])
        async def handler(m: Any) -> None:
            event.set()

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            await asyncio.wait_for(event.wait(), self.timeout)

        assert await self._drain(admin, queue) == []

    async def test_error_nacks_for_redelivery(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(
            PubSub(
                queue,
                declare=True,
                dead_letter_policy=DeadLetterPolicy(
                    queue + "-dlq", max_delivery_attempts=5
                ),
            )
        )
        async def handler(m: str, msg: PubSubMessage) -> None:
            mock(msg.delivery_attempt)
            if msg.delivery_attempt < 2:
                raise ValueError
            event.set()

        async with broker:
            await broker.start()
            await broker.declare_topic(queue + "-dlq")
            await broker.publish("hi", queue)
            await asyncio.wait_for(event.wait(), self.timeout)

        assert [c.args[0] for c in mock.call_args_list] == [1, 2]

    async def test_manual_nack_redelivers(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(
            *self.get_subscriber_params(queue)[0], ack_policy=AckPolicy.MANUAL
        )
        async def handler(m: str, msg: PubSubMessage) -> None:
            mock()
            if mock.call_count == 1:
                await msg.nack()
            else:
                await msg.ack()
                event.set()

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            await asyncio.wait_for(event.wait(), self.timeout)

        assert mock.call_count == 2

    @pytest.mark.slow()
    async def test_lease_is_extended_past_ack_deadline(
        self, queue: str, admin: Admin, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            PubSub(queue, declare=True, ack_deadline_seconds=10),
            flow_control=FlowControl(ack_deadline=10),
        )
        async def handler(m: Any) -> None:
            mock()
            # longer than the ack deadline: only the lease extension stops a redelivery
            await asyncio.sleep(13)
            event.set()

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            await asyncio.wait_for(event.wait(), 20)
            await asyncio.sleep(1)

        assert mock.call_count == 1
        assert await self._drain(admin, queue) == []

    @pytest.mark.slow()
    @pytest.mark.parametrize("workers", (1, 2))
    async def test_a_backlog_is_leased_while_it_waits(
        self, queue: str, admin: Admin, event: asyncio.Event, workers: int
    ) -> None:
        broker = self.get_broker(apply_types=True)
        count = 4 * workers
        calls: list[int] = []
        done: set[int] = set()

        @broker.subscriber(
            PubSub(queue, declare=True, ack_deadline_seconds=10),
            flow_control=FlowControl(ack_deadline=10),
            max_workers=workers,
        )
        async def handler(m: int) -> None:
            calls.append(m)
            # the last deliveries wait longer than the ack deadline for a free handler
            await asyncio.sleep(4)
            done.add(m)
            if len(done) == count:
                event.set()

        async with broker:
            await broker.start()
            await broker.publish_batch(*range(count), topic=queue)
            await asyncio.wait_for(event.wait(), 25)
            await asyncio.sleep(1)

        assert sorted(calls) == list(range(count))
        assert await self._drain(admin, queue) == []

    async def test_ack_after_stop_raises(self, queue: str, event: asyncio.Event) -> None:
        broker = self.get_broker(apply_types=True)
        kept: list[PubSubMessage] = []

        @broker.subscriber(
            *self.get_subscriber_params(queue)[0], ack_policy=AckPolicy.MANUAL
        )
        async def handler(m: str, msg: PubSubMessage) -> None:
            kept.append(msg)
            event.set()

        async with broker:
            await broker.start()
            await broker.publish("hi", queue)
            await asyncio.wait_for(event.wait(), self.timeout)

        with pytest.raises(IncorrectState):
            await kept[0].ack()

    async def test_declare_creates_subscription_with_settings(
        self, queue: str, admin: Admin
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            PubSub(
                queue,
                declare=True,
                ack_deadline_seconds=42,
                enable_message_ordering=True,
                filter='attributes.kind = "a"',
                message_retention_duration=timedelta(hours=3),
                retry_policy=RetryPolicy(
                    minimum_backoff=timedelta(seconds=20),
                    maximum_backoff=timedelta(seconds=40),
                ),
            ),
            topic=PubSubTopic(
                "t-" + queue, message_retention_duration=timedelta(hours=2)
            ),
        )

        @sub
        async def handler(m: Any) -> None: ...

        async with broker:
            await broker.start()

        created = await admin.subscriber.get_subscription(
            subscription=admin.subscription_path(queue)
        )
        assert created.topic == admin.topic_path("t-" + queue)
        assert created.ack_deadline_seconds == 42
        assert created.enable_message_ordering
        assert created.filter == 'attributes.kind = "a"'
        assert created.message_retention_duration == timedelta(hours=3)
        assert created.retry_policy.minimum_backoff == timedelta(seconds=20)
        assert created.retry_policy.maximum_backoff == timedelta(seconds=40)
        created_topic = await admin.publisher.get_topic(
            topic=admin.topic_path("t-" + queue)
        )
        assert created_topic.message_retention_duration == timedelta(hours=2)

    async def test_workers_handle_deliveries_at_once(self, queue: str) -> None:
        broker = self.get_broker()
        both_in_flight = asyncio.Event()
        in_flight = 0

        @broker.subscriber(*self.get_subscriber_params(queue)[0], max_workers=2)
        async def handler(m: Any) -> None:
            nonlocal in_flight
            in_flight += 1
            if in_flight == 2:
                both_in_flight.set()
            # one worker alone never lets the second delivery in
            await asyncio.wait_for(both_in_flight.wait(), self.timeout)

        async with broker:
            await broker.start()
            await broker.publish_batch("a", "b", topic=queue)
            await asyncio.wait_for(both_in_flight.wait(), self.timeout)

    async def test_lost_subscription_stops_and_is_logged(
        self, queue: str, admin: Admin
    ) -> None:
        logger = MagicMock()
        broker = self.get_broker(logger=logger)

        subscriber = broker.subscriber(*self.get_subscriber_params(queue)[0])

        @subscriber
        async def handler(m: Any) -> None: ...

        async with broker:
            await broker.start()
            await admin.subscriber.delete_subscription(
                subscription=admin.subscription_path(queue)
            )
            with anyio.fail_after(self.timeout):
                while subscriber.running:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(0.1)

        assert any(
            level == logging.CRITICAL
            and text.startswith(f"Subscription {queue} stopped: NotFound")
            for (level, text), _ in logger.log.call_args_list
        )


def test_flow_control_refuses_impossible_limits() -> None:
    with pytest.raises(ValueError, match="max_messages"):
        FlowControl(max_messages=0)
    with pytest.raises(ValueError, match="ack_deadline"):
        FlowControl(ack_deadline=9)
    with pytest.raises(ValueError, match="ack_deadline"):
        FlowControl(ack_deadline=601)


async def _handle_with_workers(handle: Any, deliveries: list[tuple[str, str]]) -> None:
    """Hand ``(message_id, ordering_key)`` deliveries to ``handle`` through the stream."""
    broker = PubSubBroker(project_id="p", apply_types=True)
    done = asyncio.Event()
    handled = 0

    subscriber = broker.subscriber("s", max_workers=4)

    @subscriber
    async def handler(m: Any, msg: PubSubMessage) -> None:
        nonlocal handled
        try:
            await handle(msg)
        finally:
            handled += 1
            if handled == len(deliveries):
                done.set()

    test_broker = TestPubSubBroker(broker)
    async with test_broker:
        for message_id, key in deliveries:
            received = RawReceivedMessage(ack_id=message_id)
            received.message.message_id = message_id
            received.message.ordering_key = key
            test_broker.service.backlog[subscriber.path].put_nowait(received)
        await subscriber.start()
        try:
            await asyncio.wait_for(done.wait(), 5)
        finally:
            await subscriber.stop()


@pytest.mark.asyncio()
async def test_workers_handle_an_ordering_key_in_order_and_others_alongside() -> None:
    started: dict[str, asyncio.Event] = defaultdict(asyncio.Event)
    in_flight: dict[str, int] = defaultdict(int)
    overlapped: list[str] = []
    order: dict[str, list[str]] = defaultdict(list)

    async def handle(msg: PubSubMessage) -> None:
        key = msg.ordering_key
        started[msg.message_id].set()
        order[key].append(msg.message_id)
        in_flight[key] += 1
        if key and in_flight[key] > 1:
            overlapped.append(msg.message_id)
        # each waits for a delivery of another key, or with no key, to run alongside it
        alongside = {"a1": "b1", "b1": "a1", "u1": "u2", "u2": "u1"}.get(msg.message_id)
        if alongside is not None:
            await asyncio.wait_for(started[alongside].wait(), 1)
        await asyncio.sleep(0.01)
        in_flight[key] -= 1

    await _handle_with_workers(
        handle,
        [
            ("a1", "a"),
            ("a2", "a"),
            ("a3", "a"),
            ("b1", "b"),
            ("b2", "b"),
            ("u1", ""),
            ("u2", ""),
        ],
    )

    assert overlapped == []
    # deliveries with no key go to free workers, which start them in any order
    assert sorted(order.pop("")) == ["u1", "u2"]
    assert order == {"a": ["a1", "a2", "a3"], "b": ["b1", "b2"]}


@pytest.mark.asyncio()
async def test_workers_hand_out_the_next_of_a_key_once_its_failed_one_is_nacked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    b_started = asyncio.Event()
    nack = Settler.nack

    async def record_nack(self: Settler, message: PubSubRawMessage) -> None:
        events.append(f"nack {message.ack_id}")
        await nack(self, message)

    monkeypatch.setattr(Settler, "nack", record_nack)

    async def handle(msg: PubSubMessage) -> None:
        events.append(f"start {msg.message_id}")
        if msg.message_id == "a1":
            # a1 fails only after a delivery received later has started
            await asyncio.wait_for(b_started.wait(), 1)
            raise ValueError
        if msg.message_id == "b1":
            b_started.set()

    await _handle_with_workers(handle, [("a1", "a"), ("a2", "a"), ("b1", "b")])

    assert events.index("nack a1") < events.index("start a2")


def test_workers_beyond_the_flow_limit_are_refused() -> None:
    broker = PubSubBroker(project_id="p")

    with pytest.raises(ValueError, match="max_workers=3 exceeds"):
        broker.subscriber(
            "orders", max_workers=3, flow_control=FlowControl(max_messages=2)
        )


async def _handle_past_max_lease(max_workers: int, ordering_key: str) -> list[str]:
    """Hold every worker, let ``max_lease`` pass for a waiting delivery, then go on."""
    broker = PubSubBroker(project_id="p", apply_types=True)
    subscriber = broker.subscriber(
        "s", max_workers=max_workers, flow_control=FlowControl(max_lease=0)
    )
    handled: list[str] = []
    busy = [f"busy{i}" for i in range(max_workers)]
    started = {message_id: asyncio.Event() for message_id in busy}
    last_handled = asyncio.Event()
    release = asyncio.Event()

    @subscriber
    async def handler(m: Any, msg: PubSubMessage) -> None:
        handled.append(msg.message_id)
        if msg.message_id in started:
            started[msg.message_id].set()
            await release.wait()
        if msg.message_id == "last":
            last_handled.set()

    def deliver(message_id: str) -> None:
        received = RawReceivedMessage(ack_id=message_id)
        received.message.message_id = message_id
        received.message.ordering_key = ordering_key
        test_broker.service.backlog[subscriber.path].put_nowait(received)

    test_broker = TestPubSubBroker(broker)
    async with test_broker:
        for message_id in busy:
            deliver(message_id)
        deliver("waiting")
        await subscriber.start()
        try:
            for event in started.values():
                await asyncio.wait_for(event.wait(), 1)
            settler = subscriber._settler
            assert settler is not None
            await settler.extend_leases()
            release.set()
            deliver("last")
            await asyncio.wait_for(last_handled.wait(), 1)
        finally:
            await subscriber.stop()

    return handled[max_workers:]


@pytest.mark.asyncio()
@pytest.mark.parametrize("max_workers", (1, 2))
async def test_a_delivery_dropped_at_max_lease_before_its_turn_is_not_handled(
    max_workers: int,
) -> None:
    assert await _handle_past_max_lease(max_workers, ordering_key="") == ["last"]


@pytest.mark.asyncio()
async def test_a_delivery_with_an_ordering_key_is_handled_in_its_turn_past_max_lease() -> (
    None
):
    handled = await _handle_past_max_lease(max_workers=1, ordering_key="a")

    assert handled == ["waiting", "last"]
