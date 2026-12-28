import pytest

from tests.brokers.redis.base.testclient import RedisTestclientTestcase

from .basic import RedisMemoryTestcaseConfig


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestTestclient(RedisMemoryTestcaseConfig, RedisTestclientTestcase): ...
