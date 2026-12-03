from typing import Any

import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.confluent import KafkaBroker
from tests.asyncapi.base.publisher import SerializerPublisherTestcase
from tests.asyncapi.base.v3_0_0.publisher import PublisherTestcase


@pytest.mark.confluent()
class TestArguments(SerializerPublisherTestcase, PublisherTestcase):
    broker_class = KafkaBroker

    def test_publisher_bindings(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.publisher("test")
        async def handle(msg: Any) -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
