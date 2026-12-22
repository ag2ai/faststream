from functools import partial

import pytest

from faststream.zmq import ZMQBroker
from tests.asyncapi.base.body_binding import BodyBindingTestcase
from tests.asyncapi.base.v2_6_0.basic import AsyncAPI260Factory
from tests.asyncapi.base.v3_0_0.basic import AsyncAPI300Factory

pytestmark = [pytest.mark.zmq]


class ZMQBodyBindingTestcase(BodyBindingTestcase):
    broker_class = staticmethod(
        partial(ZMQBroker, endpoint_aliases={"input": "inproc://input"})
    )


class TestArguments260(ZMQBodyBindingTestcase, AsyncAPI260Factory):
    pass


class TestArguments300(ZMQBodyBindingTestcase, AsyncAPI300Factory):
    pass
