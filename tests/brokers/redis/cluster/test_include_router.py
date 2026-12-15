import pytest

from tests.brokers.base.include_router import (
    IncludePublisherTestcase,
    IncludeSubscriberTestcase,
)

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestSubscriber(RedisClusterTestcaseConfig, IncludeSubscriberTestcase):
    pass


@pytest.mark.redis_cluster()
class TestPublisher(RedisClusterTestcaseConfig, IncludePublisherTestcase):
    pass
