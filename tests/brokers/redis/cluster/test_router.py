import pytest

from tests.brokers.redis.base.router import RedisRouterLocalTestcase, RedisRouterTestcase

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.connected()
class TestRouter(RedisClusterTestcaseConfig, RedisRouterTestcase): ...


@pytest.mark.redis_cluster()
class TestRouterLocal(RedisClusterMemoryTestcaseConfig, RedisRouterLocalTestcase): ...
