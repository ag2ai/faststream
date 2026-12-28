import pytest

from tests.brokers.redis.base.parser import (
    RedisCustomParserTestcase,
    RedisFormatsTestcase,
    RedisTestBrokerFormatsTestcase,
)

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.connected()
class TestCustomParser(RedisClusterTestcaseConfig, RedisCustomParserTestcase): ...


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestFormats(RedisClusterTestcaseConfig, RedisFormatsTestcase): ...


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestTestBrokerFormats(
    RedisClusterMemoryTestcaseConfig, RedisTestBrokerFormatsTestcase
): ...
