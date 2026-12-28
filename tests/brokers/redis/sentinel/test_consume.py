import pytest

from tests.brokers.redis.base.consume import (
    RedisConsumeListTestcase,
    RedisConsumeStreamTestcase,
    RedisNativeConsumeTestcase,
)

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestConsume(RedisSentinelTestcaseConfig, RedisNativeConsumeTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestConsumeList(RedisSentinelTestcaseConfig, RedisConsumeListTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestConsumeStream(RedisSentinelTestcaseConfig, RedisConsumeStreamTestcase): ...
