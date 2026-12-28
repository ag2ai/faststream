import pytest

from tests.brokers.redis.base.reentrancy import RedisReentrancyTestcase

from .basic import RedisSentinelMemoryTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestReentrancy(RedisSentinelMemoryTestcaseConfig, RedisReentrancyTestcase): ...
