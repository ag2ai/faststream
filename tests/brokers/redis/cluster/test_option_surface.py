import pytest

from faststream.redis import RedisClusterBroker, RedisPublisher, RedisRoute, RedisRouter
from tests.brokers.base.option_surface import (
    assert_every_level_takes_the_options_the_broker_takes,
)


@pytest.mark.redis_cluster()
def test_every_level_takes_the_options_the_broker_takes() -> None:
    assert_every_level_takes_the_options_the_broker_takes(
        RedisClusterBroker,
        RedisRouter,
        RedisRoute,
        RedisPublisher,
    )
