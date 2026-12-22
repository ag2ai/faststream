import pytest

from faststream.zmq import ZMQBroker
from tests.brokers.base.connection import BrokerConnectionTestcase
from tests.brokers.base.consume import BrokerConsumeTestcase, BrokerRealConsumeTestcase
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@pytest.mark.connected()
class TestConnection(BrokerConnectionTestcase):
    broker = ZMQBroker

    @pytest.fixture()
    def settings(self) -> None:
        return None


@pytest.mark.connected()
class TestConsume(ZMQConnectedTestcaseConfig, BrokerRealConsumeTestcase):
    pass


class TestMemoryConsume(ZMQMemoryTestcaseConfig, BrokerConsumeTestcase):
    pass
