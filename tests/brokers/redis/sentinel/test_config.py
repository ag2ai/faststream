import pytest

from tests.brokers.redis.base.config import RedisConfigTestcase

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
class TestConfig(RedisSentinelTestcaseConfig, RedisConfigTestcase): ...
