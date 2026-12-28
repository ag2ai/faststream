from typing import Any

import pytest

from faststream.redis import RedisClusterBroker
from faststream.redis.fastapi import RedisRouter as StreamRouter
from tests.brokers.redis.base.fastapi import (
    RedisFastAPILocalTestcase,
    RedisFastAPITestcase,
)

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


class ClusterStreamRouter(StreamRouter):
    broker_class = RedisClusterBroker
    broker: RedisClusterBroker

    def __init__(self, url: str = "redis://localhost:7001", **kwargs: Any) -> None:
        super().__init__(url, **kwargs)


@pytest.mark.redis_cluster()
@pytest.mark.connected()
class TestRouter(RedisClusterTestcaseConfig, RedisFastAPITestcase):
    router_class = ClusterStreamRouter


@pytest.mark.redis_cluster()
class TestRouterLocal(RedisClusterMemoryTestcaseConfig, RedisFastAPILocalTestcase):
    router_class = ClusterStreamRouter
