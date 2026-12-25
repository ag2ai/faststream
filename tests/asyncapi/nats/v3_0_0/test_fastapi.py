from typing import Any

import pytest

from faststream.nats import JStream, TestNatsBroker
from faststream.nats.fastapi import NatsRouter
from faststream.specification.base import Specification
from tests.asyncapi.base.v3_0_0.arguments import FastAPICompatible
from tests.asyncapi.base.v3_0_0.fastapi import FastAPITestCase
from tests.asyncapi.base.v3_0_0.publisher import PublisherTestcase


@pytest.mark.nats()
class TestRouterArguments(FastAPITestCase, FastAPICompatible):
    broker_class = NatsRouter
    router_class = NatsRouter
    broker_wrapper = staticmethod(TestNatsBroker)

    def get_spec(self, *routers: Any) -> Specification:
        return super().get_spec(*(router.broker for router in routers))

    def test_jetstream_reply_address_description(self) -> None:
        router = NatsRouter()

        @router.subscriber(
            "requests",
            stream=JStream("events"),
            title="RPC",
            reply_address_description="Caller inbox",
        )
        async def handler() -> str: ...

        doc = self.get_spec(router).to_jsonable()
        assert doc["operations"]["RPC"]["reply"]["address"] == {
            "location": "$message.header#/reply_to",
            "description": "Caller inbox",
        }


@pytest.mark.nats()
class TestRouterPublisher(PublisherTestcase):
    broker_class = NatsRouter

    def get_spec(self, *routers: Any) -> Specification:
        return super().get_spec(*(router.broker for router in routers))
