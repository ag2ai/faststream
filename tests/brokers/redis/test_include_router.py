from typing import Any

import pytest

from faststream.exceptions import SetupError
from faststream.redis import RedisBroker, RedisRouter
from tests.brokers.base.include_router import (
    IncludePublisherTestcase,
    IncludeSubscriberTestcase,
)

from .basic import RedisTestcaseConfig


@pytest.mark.redis()
class TestSubscriber(RedisTestcaseConfig, IncludeSubscriberTestcase):
    def test_rejected_broker_is_not_attached(self) -> None:
        router = RedisRouter()
        broker: Any = RedisBroker()

        with pytest.raises(SetupError, match="RedisBrokerConfig"):
            router.include_router(broker)

        assert broker.parent is None
        assert not router.routers


@pytest.mark.redis()
class TestPublisher(RedisTestcaseConfig, IncludePublisherTestcase):
    pass
