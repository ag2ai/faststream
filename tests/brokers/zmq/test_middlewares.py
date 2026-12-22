import pytest

from faststream.zmq import ZMQBroker
from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    LocalMiddlewareTestcase,
    MiddlewaresOrderTestcase,
)
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestMiddleware(ZMQMemoryTestcaseConfig, LocalMiddlewareTestcase):
    pass


class TestExceptionMiddleware(ZMQMemoryTestcaseConfig, ExceptionMiddlewareTestcase):
    pass


class TestMiddlewareOrder(ZMQMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    @staticmethod
    async def publish_to_router(broker: ZMQBroker, queue: str) -> None:
        await broker.publish(None, queue, topic=queue)
