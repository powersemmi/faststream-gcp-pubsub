from typing import Any

import pytest

from faststream_gcp_pubsub import PubSubBroker, PubSubRouter, PubSubTopic
from faststream_gcp_pubsub.testing import (
    InMemoryConnection,
    InMemoryService,
    _InMemoryPublisherClient,
)


@pytest.fixture()
def created_topics(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    names: list[str] = []

    async def create_topic(self: Any, request: Any) -> None:
        names.append(request.name)

    monkeypatch.setattr(_InMemoryPublisherClient, "create_topic", create_topic)
    return names


@pytest.mark.asyncio()
async def test_publisher_declares_the_topic_with_the_router_prefix(
    created_topics: list[str],
) -> None:
    broker = PubSubBroker(project_id="p")
    router = PubSubRouter(prefix="pre-")
    publisher = router.publisher(PubSubTopic("orders", declare=True))
    broker.include_router(router)
    broker.config.broker_config._connection = InMemoryConnection(InMemoryService())  # type: ignore[assignment]

    await publisher.start()

    assert created_topics == ["projects/p/topics/pre-orders"]


FULL_TOPIC = "projects/other/topics/orders"
FULL_SUBSCRIPTION = "projects/other/subscriptions/orders-sub"


def test_a_full_name_is_kept_under_a_router_prefix() -> None:
    broker = PubSubBroker(project_id="p")
    router = PubSubRouter(prefix="pre-")
    publisher = router.publisher(FULL_TOPIC)
    subscriber = router.subscriber(FULL_SUBSCRIPTION, topic=FULL_TOPIC)
    broker.include_router(router)

    assert publisher.topic == FULL_TOPIC
    (publisher_spec,) = publisher.schema().values()
    assert publisher_spec.address == FULL_TOPIC
    assert subscriber.subscription == FULL_SUBSCRIPTION
    assert subscriber.path == FULL_SUBSCRIPTION
    assert subscriber.topic == FULL_TOPIC
    (subscriber_spec,) = subscriber.schema().values()
    assert subscriber_spec.address == FULL_TOPIC
    assert FULL_SUBSCRIPTION in (subscriber_spec.description or "")


def test_a_short_name_gets_the_router_prefix() -> None:
    router = PubSubRouter(prefix="pre-")
    subscriber = router.subscriber("orders-sub", topic="orders")

    assert subscriber.subscription == "pre-orders-sub"
    assert subscriber.topic == "pre-orders"


def test_a_subscription_full_name_without_a_topic_is_attached_to_the_topic_of_that_name() -> (
    None
):
    broker = PubSubBroker(project_id="p")
    subscriber = broker.subscriber(FULL_SUBSCRIPTION)

    assert subscriber.topic == "projects/other/topics/orders-sub"
