import pytest

from tests.brokers.redis.base.autoclaim import RedisAutoClaimTestcase

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.connected()
@pytest.mark.slow()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestAutoClaim(RedisSentinelTestcaseConfig, RedisAutoClaimTestcase): ...
