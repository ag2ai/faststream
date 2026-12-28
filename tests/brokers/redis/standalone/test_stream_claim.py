import pytest

from tests.brokers.redis.base.stream_claim import (
    StreamClaimMemoryTestcase,
    StreamClaimTestcase,
)

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestXReadGroupClaim(RedisTestcaseConfig, StreamClaimTestcase): ...


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestXReadGroupClaimMemory(RedisMemoryTestcaseConfig, StreamClaimMemoryTestcase): ...
