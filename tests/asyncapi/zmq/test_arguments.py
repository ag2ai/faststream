from typing import Any

import pytest

from faststream.zmq import ZMQBroker
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v2_6_0.basic import AsyncAPI260Factory
from tests.asyncapi.base.v3_0_0.basic import AsyncAPI300Factory
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq]


class ZMQBodyBindingTestcase(ZMQMemoryTestcaseConfig, BodyBindingTestcase):
    def broker_class(self, **kwargs: Any) -> ZMQBroker:
        return self.get_broker(endpoint_aliases={"input": "inproc://input"}, **kwargs)


class TestArguments260(ZMQBodyBindingTestcase, AsyncAPI260Factory):
    pass


class TestArguments300(ZMQBodyBindingTestcase, AsyncAPI300Factory):
    pass
