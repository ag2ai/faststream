import pytest

from tests.brokers.redis.base.pubsub import RedisPubSubTestcase

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestPubSub(RedisClusterTestcaseConfig, RedisPubSubTestcase): ...
