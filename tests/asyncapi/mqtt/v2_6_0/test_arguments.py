from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.mqtt import MQTTBroker
from tests.asyncapi.base.arguments import SerializerArgumentsTestcase
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v2_6_0.arguments import ArgumentsTestcase


@pytest.mark.mqtt()
class TestArguments(SerializerArgumentsTestcase, BodyBindingTestcase, ArgumentsTestcase):
    broker_class = MQTTBroker

    def test_reply_address_description_omitted(self) -> None:
        broker = self.broker_class(version="5.0")

        @broker.subscriber(
            "requests", title="RPC", reply_address_description="Client response topic"
        )
        async def handler() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert "bindings" not in doc["components"]["messages"]["RPC:Message"]

    def test_subscriber_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
