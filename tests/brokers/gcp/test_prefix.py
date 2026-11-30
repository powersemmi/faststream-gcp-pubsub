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
