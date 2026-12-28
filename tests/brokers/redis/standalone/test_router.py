import pytest

from tests.brokers.redis.base.router import RedisRouterLocalTestcase, RedisRouterTestcase

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.connected()
class TestRouter(RedisTestcaseConfig, RedisRouterTestcase): ...


@pytest.mark.redis()
class TestRouterLocal(RedisMemoryTestcaseConfig, RedisRouterLocalTestcase): ...
