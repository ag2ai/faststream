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

    def test_reply_address_description_on_request(self) -> None:
        broker = self.broker_class(version="5.0")

        @broker.subscriber(
            "requests", title="RPC", reply_address_description="Client response topic"
        )
        async def handler() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        messages = doc["components"]["messages"]
        assert messages["RPC:SubscribeMessage"]["bindings"] == {
            "mqtt": {
                "responseTopic": {
                    "type": "string",
                    "description": "Client response topic",
                },
                "bindingVersion": "0.2.0",
            },
        }
        assert "bindings" not in messages["RPC:Reply:Message"]
        assert "address" not in doc["operations"]["RPC"]["reply"]

    def test_no_response_topic_when_reply_disabled(self) -> None:
        broker = self.broker_class(version="5.0")

        @broker.subscriber(
            "requests",
            title="RPC",
            no_reply=True,
            reply_address_description="Client response topic",
        )
        async def handler() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert "reply" not in doc["operations"]["RPC"]
        assert "bindings" not in doc["components"]["messages"]["RPC:SubscribeMessage"]

    def test_no_reply_in_mqtt_311(self) -> None:
        broker = self.broker_class(version="3.1.1")

        @broker.subscriber(
            "requests", title="RPC", reply_address_description="Client response topic"
        )
        async def handler() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert "reply" not in doc["operations"]["RPC"]
        assert set(doc["channels"]) == {"RPC"}
        assert set(doc["components"]["messages"]) == {"RPC:SubscribeMessage"}
        assert "bindings" not in doc["components"]["messages"]["RPC:SubscribeMessage"]

    def test_subscriber_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
