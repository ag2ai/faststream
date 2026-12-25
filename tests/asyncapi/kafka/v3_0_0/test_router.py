from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.kafka import KafkaBroker, KafkaPublisher, KafkaRoute, KafkaRouter
from faststream.specification import Specification
from tests.asyncapi.base.v3_0_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v3_0_0.publisher import PublisherTestcase
from tests.asyncapi.base.v3_0_0.router import RouterTestcase


@pytest.mark.kafka()
class TestRouter(RouterTestcase):
    broker_class = KafkaBroker
    router_class = KafkaRouter
    route_class = KafkaRoute
    publisher_class = KafkaPublisher

    def test_route_reply_address_description(self) -> None:
        async def handler() -> str: ...

        route = KafkaRoute(
            handler, "requests", title="RPC", reply_address_description="Reply topic"
        )
        router = KafkaRouter(handlers=(route,))
        broker = KafkaBroker(routers=(router,))

        doc = self.get_spec(broker).to_jsonable()
        address = doc["operations"]["RPC"]["reply"]["address"]
        assert address["description"] == "Reply topic"

    def test_prefix(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        router = self.router_class(prefix="test_")

        @router.subscriber("test", no_reply=True)
        async def handle(msg: Any) -> None: ...

        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json


@pytest.mark.kafka()
class TestRouterArguments(ArgumentsTestcase):
    broker_class = KafkaRouter

    def get_spec(self, *broker: Any) -> Specification:
        return super().get_spec(KafkaBroker(routers=broker))


@pytest.mark.kafka()
class TestRouterPublisher(PublisherTestcase):
    broker_class = KafkaRouter

    def get_spec(self, *broker: Any) -> Specification:
        return super().get_spec(KafkaBroker(routers=broker))
