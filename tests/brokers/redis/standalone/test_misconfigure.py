import pytest

from tests.brokers.redis.base.misconfigure import (
    RedisDriverAnnotationsTestcase,
    RedisMisconfigureTestcase,
)

from .basic import RedisMemoryTestcaseConfig, RedisTestcaseConfig


@pytest.mark.redis()
class TestMisconfigure(RedisTestcaseConfig, RedisMisconfigureTestcase): ...


@pytest.mark.redis()
class TestDriverAnnotations(
    RedisMemoryTestcaseConfig, RedisDriverAnnotationsTestcase
): ...
