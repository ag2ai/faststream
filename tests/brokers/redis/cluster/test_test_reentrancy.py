import pytest

from tests.brokers.redis.base.reentrancy import RedisReentrancyTestcase

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestReentrancy(RedisClusterMemoryTestcaseConfig, RedisReentrancyTestcase): ...
