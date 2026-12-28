import pytest

from tests.brokers.redis.base.publish import RedisPipelinePublishTestcase

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestPublish(RedisSentinelTestcaseConfig, RedisPipelinePublishTestcase): ...
