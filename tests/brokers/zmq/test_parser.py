import pytest

from tests.brokers.base.parser import CustomParserTestcase
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio, pytest.mark.connected]


class TestParser(ZMQConnectedTestcaseConfig, CustomParserTestcase):
    decoded_hello = "hello"
