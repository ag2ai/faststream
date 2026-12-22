import pytest

from tests.brokers.base.publish import PublisherTestcase
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@pytest.mark.connected()
class TestPublish(ZMQConnectedTestcaseConfig, PublisherTestcase):
    pass


class TestMemoryPublish(ZMQMemoryTestcaseConfig, PublisherTestcase):
    pass
