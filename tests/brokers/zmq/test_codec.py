import pytest

from tests.brokers.base.codec import CodecTestcase
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig


@pytest.mark.zmq()
class TestZMQCodec(ZMQMemoryTestcaseConfig, CodecTestcase):
    pass
