import pytest

from tests.brokers.redis.base.publish import RedisPipelinePublishTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestPublish(RedisTestcaseConfig, RedisPipelinePublishTestcase): ...
