import pytest

from tests.brokers.redis.base.delivery_count import RedisDeliveryCountTestcase

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestDeliveryCount(RedisSentinelTestcaseConfig, RedisDeliveryCountTestcase): ...
