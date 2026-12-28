import pytest

from tests.brokers.redis.base.consume import (
    RedisConsumeListTestcase,
    RedisConsumeStreamTestcase,
    RedisConsumeTestcase,
)

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestConsume(RedisClusterTestcaseConfig, RedisConsumeTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestConsumeList(RedisClusterTestcaseConfig, RedisConsumeListTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestConsumeStream(RedisClusterTestcaseConfig, RedisConsumeStreamTestcase): ...
