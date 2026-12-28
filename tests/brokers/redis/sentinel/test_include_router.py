import pytest

from tests.brokers.base.include_router import (
    IncludePublisherTestcase,
    IncludeSubscriberTestcase,
)

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
class TestSubscriber(RedisSentinelTestcaseConfig, IncludeSubscriberTestcase):
    pass


@pytest.mark.redis_sentinel()
class TestPublisher(RedisSentinelTestcaseConfig, IncludePublisherTestcase):
    pass
