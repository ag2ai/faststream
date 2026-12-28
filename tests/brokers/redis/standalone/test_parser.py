import pytest

from tests.brokers.redis.base.parser import (
    RedisCustomParserTestcase,
    RedisFormatsTestcase,
    RedisTestBrokerFormatsTestcase,
)

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.connected()
class TestCustomParser(RedisTestcaseConfig, RedisCustomParserTestcase): ...


@pytest.mark.redis()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestFormats(RedisTestcaseConfig, RedisFormatsTestcase): ...


@pytest.mark.redis()
@pytest.mark.asyncio()
class TestTestBrokerFormats(
    RedisMemoryTestcaseConfig, RedisTestBrokerFormatsTestcase
): ...
