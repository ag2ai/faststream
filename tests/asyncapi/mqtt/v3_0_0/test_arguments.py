from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.mqtt import MQTTBroker
from tests.asyncapi.base.arguments import SerializerArgumentsTestcase
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v3_0_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v3_0_0.reply import ReplyTestcase


@pytest.mark.mqtt()
class TestArguments(
    SerializerArgumentsTestcase, BodyBindingTestcase, ArgumentsTestcase, ReplyTestcase
):
    broker_class = MQTTBroker

    def test_no_reply_in_mqtt_311(self) -> None:
        broker = self.broker_class(version="3.1.1")

        @broker.subscriber("requests", title="RPC")
        async def handler() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert "reply" not in doc["operations"]["RPC"]
        assert set(doc["channels"]) == {"RPC"}
        assert set(doc["components"]["messages"]) == {"RPC:SubscribeMessage"}

    def test_subscriber_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
