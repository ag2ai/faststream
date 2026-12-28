import pytest

from tests.brokers.redis.base.reentrancy import RedisReentrancyTestcase

from .basic import RedisMemoryTestcaseConfig


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestReentrancy(RedisMemoryTestcaseConfig, RedisReentrancyTestcase): ...
