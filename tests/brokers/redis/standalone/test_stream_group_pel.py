import pytest

from tests.brokers.redis.base.stream_group_pel import RedisStreamGroupPELTestcase

from .basic import RedisMemoryTestcaseConfig


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestStreamGroupPEL(RedisMemoryTestcaseConfig, RedisStreamGroupPELTestcase): ...
