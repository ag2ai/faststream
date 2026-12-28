import pytest

from tests.brokers.redis.base.delivery_count import RedisDeliveryCountTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestDeliveryCount(RedisTestcaseConfig, RedisDeliveryCountTestcase): ...
