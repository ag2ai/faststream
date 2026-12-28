import pytest

from tests.brokers.redis.base.stream_group_pel import RedisStreamGroupPELTestcase

from .basic import RedisSentinelMemoryTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestStreamGroupPEL(
    RedisSentinelMemoryTestcaseConfig, RedisStreamGroupPELTestcase
): ...
