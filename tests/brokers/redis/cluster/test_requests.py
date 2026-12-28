import pytest

from tests.brokers.redis.base.requests import (
    RedisRealRequestsTestcase,
    RedisRequestsTestcase,
)

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.connected()
class TestRealRequests(RedisClusterTestcaseConfig, RedisRealRequestsTestcase): ...


@pytest.mark.redis_cluster()
class TestRequestTestClient(RedisClusterMemoryTestcaseConfig, RedisRequestsTestcase): ...
