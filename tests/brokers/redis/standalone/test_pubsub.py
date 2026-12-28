import pytest

from tests.brokers.redis.base.pubsub import RedisPubSubTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestPubSub(RedisTestcaseConfig, RedisPubSubTestcase): ...
