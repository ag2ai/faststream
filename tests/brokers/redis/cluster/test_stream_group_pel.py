import pytest

from tests.brokers.redis.base.stream_group_pel import RedisStreamGroupPELTestcase

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestStreamGroupPEL(
    RedisClusterMemoryTestcaseConfig, RedisStreamGroupPELTestcase
): ...
