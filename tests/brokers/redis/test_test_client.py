import pytest

from .basic import RedisMemoryTestcaseConfig
from .testclient import RedisTestclientTestcase


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestTestclient(RedisMemoryTestcaseConfig, RedisTestclientTestcase): ...
