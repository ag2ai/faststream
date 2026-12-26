import pytest
from syrupy.assertion import SnapshotAssertion

from faststream.confluent import KafkaBroker
from tests.asyncapi.base.v3_0_0.naming import NamingTestCase


@pytest.mark.confluent()
class TestNaming(NamingTestCase):
    broker_class = KafkaBroker

    def test_base(self, snapshot_json: SnapshotAssertion) -> None:
        broker = self.broker_class()

        @broker.subscriber("test", no_reply=True)
        async def handle() -> None: ...

        schema = self.get_spec(broker).to_jsonable()

        assert schema == snapshot_json
