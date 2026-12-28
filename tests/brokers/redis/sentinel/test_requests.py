import pytest

from tests.brokers.redis.base.requests import (
    RedisRealRequestsTestcase,
    RedisRequestsTestcase,
)

from .basic import RedisSentinelMemoryTestcaseConfig, RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
class TestRealRequests(RedisSentinelTestcaseConfig, RedisRealRequestsTestcase): ...


@pytest.mark.redis_sentinel()
class TestRequestTestClient(RedisSentinelMemoryTestcaseConfig, RedisRequestsTestcase): ...
