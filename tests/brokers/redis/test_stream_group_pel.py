import pytest

from .basic import RedisMemoryTestcaseConfig
from .stream_group_pel import RedisStreamGroupPELTestcase


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestStreamGroupPEL(RedisMemoryTestcaseConfig, RedisStreamGroupPELTestcase): ...
