from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.nats import JStream, NatsBroker, PullSub
from tests.asyncapi.base.arguments import SerializerArgumentsTestcase
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v3_0_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v3_0_0.reply import ReplyTestcase


@pytest.mark.nats()
class TestArguments(
    SerializerArgumentsTestcase, BodyBindingTestcase, ArgumentsTestcase, ReplyTestcase
):
    broker_class = NatsBroker

    def test_jetstream_reply(self) -> None:
        broker = self.broker_class()
        stream = JStream("events")

        @broker.subscriber("push", title="Push", stream=stream)
        async def push() -> int: ...

        @broker.subscriber("pull", title="Pull", stream=stream, pull_sub=PullSub())
        async def pull() -> int: ...

        with pytest.warns(RuntimeWarning, match="ignored"):

            @broker.subscriber(
                "concurrent",
                title="Concurrent",
                stream=stream,
                pull_sub=PullSub(batch=True),
                max_workers=2,
            )
            async def concurrent() -> int: ...

        doc = self.get_spec(broker).to_jsonable()
        for key in ("Push", "Pull", "Concurrent"):
            assert doc["operations"][key]["reply"]["address"] == {
                "location": "$message.header#/reply_to",
            }

    def test_no_reply_in_jetstream_batch(self) -> None:
        broker = self.broker_class()

        @broker.subscriber(
            "batch", title="Batch", stream=JStream("events"), pull_sub=PullSub(batch=True)
        )
        async def batch() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert "reply" not in doc["operations"]["Batch"]
        assert set(doc["channels"]) == {"Batch"}
        assert set(doc["components"]["messages"]) == {"Batch:SubscribeMessage"}

    def test_subscriber_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
