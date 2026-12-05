import pytest

from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    MiddlewareTestcase,
    MiddlewaresOrderTestcase,
)

from .basic import (
    RedisClusterMemoryTestcaseConfig,
    RedisClusterTestcaseConfig,
)


@pytest.mark.redis_cluster()
class TestMiddlewaresOrder(RedisClusterMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    pass


@pytest.mark.slow()
@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestMiddlewares(RedisClusterTestcaseConfig, MiddlewareTestcase):
    pass


@pytest.mark.slow()
@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestExceptionMiddlewares(RedisClusterTestcaseConfig, ExceptionMiddlewareTestcase):
    pass
