import pytest

from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    MiddlewareTestcase,
    MiddlewaresOrderTestcase,
)

from .basic import (
    RedisSentinelMemoryTestcaseConfig,
    RedisSentinelTestcaseConfig,
)


@pytest.mark.redis_sentinel()
class TestMiddlewaresOrder(RedisSentinelMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    pass


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
class TestMiddlewares(RedisSentinelTestcaseConfig, MiddlewareTestcase):
    pass


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
class TestExceptionMiddlewares(RedisSentinelTestcaseConfig, ExceptionMiddlewareTestcase):
    pass
