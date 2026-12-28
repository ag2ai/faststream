import pytest

from tests.brokers.redis.base.requests import (
    RedisRealRequestsTestcase,
    RedisRequestsTestcase,
)

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.connected()
class TestRealRequests(RedisTestcaseConfig, RedisRealRequestsTestcase): ...


@pytest.mark.redis()
class TestRequestTestClient(RedisMemoryTestcaseConfig, RedisRequestsTestcase): ...
