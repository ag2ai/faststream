import pytest

from tests.brokers.redis.base.parser import (
    RedisCustomParserTestcase,
    RedisFormatsTestcase,
    RedisTestBrokerFormatsTestcase,
)

from .basic import RedisSentinelMemoryTestcaseConfig, RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
class TestCustomParser(RedisSentinelTestcaseConfig, RedisCustomParserTestcase): ...


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestFormats(RedisSentinelTestcaseConfig, RedisFormatsTestcase): ...


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestTestBrokerFormats(
    RedisSentinelMemoryTestcaseConfig, RedisTestBrokerFormatsTestcase
): ...
