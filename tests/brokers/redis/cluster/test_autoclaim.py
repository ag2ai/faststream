import pytest

from tests.brokers.redis.base.autoclaim import RedisAutoClaimTestcase

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestAutoClaim(RedisClusterTestcaseConfig, RedisAutoClaimTestcase): ...
