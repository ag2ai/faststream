import pytest

from tests.brokers.redis.base.consume import (
    RedisConsumeListTestcase,
    RedisConsumeStreamTestcase,
    RedisNativeConsumeTestcase,
)

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsume(RedisTestcaseConfig, RedisNativeConsumeTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsumeList(RedisTestcaseConfig, RedisConsumeListTestcase): ...


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsumeStream(RedisTestcaseConfig, RedisConsumeStreamTestcase): ...
