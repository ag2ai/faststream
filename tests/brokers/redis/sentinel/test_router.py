import pytest

from tests.brokers.redis.base.router import RedisRouterLocalTestcase, RedisRouterTestcase

from .basic import RedisSentinelMemoryTestcaseConfig, RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
class TestRouter(RedisSentinelTestcaseConfig, RedisRouterTestcase): ...


@pytest.mark.redis_sentinel()
class TestRouterLocal(RedisSentinelMemoryTestcaseConfig, RedisRouterLocalTestcase): ...
