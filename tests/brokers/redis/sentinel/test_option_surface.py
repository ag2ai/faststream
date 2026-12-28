import pytest

from faststream.redis import RedisPublisher, RedisRoute, RedisRouter, RedisSentinelBroker
from tests.brokers.base.option_surface import (
    assert_every_level_takes_the_options_the_broker_takes,
)


@pytest.mark.redis_sentinel()
def test_every_level_takes_the_options_the_broker_takes() -> None:
    assert_every_level_takes_the_options_the_broker_takes(
        RedisSentinelBroker,
        RedisRouter,
        RedisRoute,
        RedisPublisher,
    )
