import pytest

from tests.brokers.redis.base.stream_claim import (
    StreamClaimMemoryTestcase,
    StreamClaimTestcase,
)

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestXReadGroupClaim(RedisClusterTestcaseConfig, StreamClaimTestcase): ...


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestXReadGroupClaimMemory(
    RedisClusterMemoryTestcaseConfig, StreamClaimMemoryTestcase
): ...
