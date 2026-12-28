import pytest

from faststream.redis.fastapi import RedisRouter as StreamRouter
from tests.brokers.redis.base.fastapi import (
    RedisFastAPILocalTestcase,
    RedisFastAPITestcase,
)

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.connected()
class TestRouter(RedisTestcaseConfig, RedisFastAPITestcase):
    router_class = StreamRouter


@pytest.mark.redis()
class TestRouterLocal(RedisMemoryTestcaseConfig, RedisFastAPILocalTestcase):
    router_class = StreamRouter
