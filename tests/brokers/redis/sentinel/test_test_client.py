import pytest

from tests.brokers.redis.base.testclient import RedisTestclientTestcase

from .basic import RedisSentinelMemoryTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestTestclient(RedisSentinelMemoryTestcaseConfig, RedisTestclientTestcase): ...
