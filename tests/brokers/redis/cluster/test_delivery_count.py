import pytest

from tests.brokers.redis.base.delivery_count import RedisDeliveryCountTestcase

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestDeliveryCount(RedisClusterTestcaseConfig, RedisDeliveryCountTestcase): ...
