import socket
from functools import partial
from inspect import signature

import pytest
from dirty_equals import IsPartialDict
from redis.asyncio import Redis
from redis.asyncio.sentinel import SentinelConnectionPool

from faststream.exceptions import SetupError
from faststream.redis import RedisSentinelBroker
from faststream.redis.fastapi import RedisSentinelRouter
from tests.brokers.redis.base.fastapi import (
    RedisFastAPILocalTestcase,
    RedisFastAPITestcase,
)

from .basic import (
    MASTER_NAME,
    SENTINELS,
    RedisSentinelMemoryTestcaseConfig,
    RedisSentinelTestcaseConfig,
)

sentinel_router = partial(
    RedisSentinelRouter, sentinels=SENTINELS, sentinel_master_name=MASTER_NAME
)


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
class TestRouter(RedisSentinelTestcaseConfig, RedisFastAPITestcase):
    router_class = staticmethod(sentinel_router)


@pytest.mark.redis_sentinel()
class TestRouterLocal(RedisSentinelMemoryTestcaseConfig, RedisFastAPILocalTestcase):
    router_class = staticmethod(sentinel_router)


@pytest.mark.redis_sentinel()
class TestRouterConfig:
    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        "as_list", (pytest.param(True, id="list"), pytest.param(False, id="tuple"))
    )
    async def test_router_builds_sentinel_broker(self, queue: str, as_list: bool) -> None:
        nodes = (("sentinel-1", 26379), ("sentinel-2", 26380))
        router = RedisSentinelRouter(
            sentinels=list(nodes) if as_list else nodes,
            sentinel_master_name=queue,
            socket_read_size=8192,
            socket_type=socket.SOCK_STREAM,
            socket_timeout=1.0,
        )
        assert isinstance(router.broker, RedisSentinelBroker)

        async with router.broker as broker:
            client = await broker.connect()
            pool = client.connection_pool
            assert isinstance(pool, SentinelConnectionPool)
            assert pool.service_name == queue
            assert pool.connection_kwargs == IsPartialDict({
                "socket_type": socket.SOCK_STREAM,
                "socket_read_size": 8192,
            })
            discovery_options = {"socket_timeout": 1.0}
            if "socket_read_size" in signature(Redis).parameters:
                discovery_options["socket_read_size"] = 8192
            assert [
                node.connection_pool.connection_kwargs
                for node in pool.sentinel_manager.sentinels
            ] == [
                IsPartialDict({"host": host, "port": port, **discovery_options})
                for host, port in nodes
            ]

    def test_router_requires_master_name(self) -> None:
        with pytest.raises(SetupError, match="sentinel_master_name"):
            RedisSentinelRouter(sentinels=SENTINELS)
