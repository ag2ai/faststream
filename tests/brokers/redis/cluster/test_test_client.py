import pytest

from tests.brokers.redis.testclient import RedisTestclientTestcase

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestTestclient(RedisClusterMemoryTestcaseConfig, RedisTestclientTestcase): ...
