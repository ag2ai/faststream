from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.redis import RedisBroker, StreamSub
from tests.asyncapi.base.arguments import SerializerArgumentsTestcase
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v3_0_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v3_0_0.reply import ReplyTestcase


@pytest.mark.redis()
class TestArguments(
    SerializerArgumentsTestcase, BodyBindingTestcase, ArgumentsTestcase, ReplyTestcase
):
    broker_class = RedisBroker
    reply_header = True

    def test_channel_subscriber(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json

    def test_channel_pattern_subscriber(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test.{path}")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json

    def test_list_subscriber(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber(list="test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json

    def test_stream_subscriber(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber(stream="test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json

    def test_stream_group_subscriber(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber(stream=StreamSub("test", group="group", consumer="consumer"))
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
