import pytest

from tests.brokers.redis.base.stream_claim import (
    StreamClaimMemoryTestcase,
    StreamClaimTestcase,
)

from .basic import RedisSentinelMemoryTestcaseConfig, RedisSentinelTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestXReadGroupClaim(RedisSentinelTestcaseConfig, StreamClaimTestcase): ...


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestXReadGroupClaimMemory(
    RedisSentinelMemoryTestcaseConfig, StreamClaimMemoryTestcase
): ...
