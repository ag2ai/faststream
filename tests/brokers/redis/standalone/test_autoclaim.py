import pytest

from tests.brokers.redis.base.autoclaim import RedisAutoClaimTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.slow()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestAutoClaim(RedisTestcaseConfig, RedisAutoClaimTestcase): ...
