import pytest

from tests.brokers.redis.base.pubsub import RedisPubSubTestcase

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestPubSub(RedisSentinelTestcaseConfig, RedisPubSubTestcase): ...
