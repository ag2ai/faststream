import pytest

from tests.brokers.redis.base.misconfigure import (
    RedisDriverAnnotationsTestcase,
    RedisMisconfigureTestcase,
)

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestMisconfigure(RedisClusterTestcaseConfig, RedisMisconfigureTestcase): ...


@pytest.mark.redis_cluster()
class TestDriverAnnotations(
    RedisClusterMemoryTestcaseConfig, RedisDriverAnnotationsTestcase
): ...
