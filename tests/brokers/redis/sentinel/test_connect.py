from unittest.mock import patch

import anyio
import pytest
from dirty_equals import IsPartialDict
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.asyncio.sentinel import MasterNotFoundError, SentinelConnectionPool
from redis.backoff import NoBackoff
from redis.exceptions import TimeoutError as RedisTimeoutError

from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import MASTER_NAME, SENTINELS, RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestConnection(RedisSentinelTestcaseConfig, BrokerConnectionTestcase):
    @pytest.mark.parametrize(
        "as_list", (pytest.param(True, id="list"), pytest.param(False, id="tuple"))
    )
    async def test_builds_sentinel_pool(self, as_list: bool) -> None:
        nodes = (("sentinel-1", 26379), ("sentinel-2", 26379))
        async with self.get_broker(
            sentinels=list(nodes) if as_list else nodes,
            socket_timeout=2.0,
            sentinel_kwargs={"socket_timeout": 1.0},
        ) as broker:
            client = await broker.connect()
            pool = client.connection_pool
            assert isinstance(pool, SentinelConnectionPool)
            assert pool.service_name == MASTER_NAME
            assert pool.connection_kwargs == IsPartialDict({"socket_timeout": 2.0})
            assert [
                node.connection_pool.connection_kwargs
                for node in pool.sentinel_manager.sentinels
            ] == [
                IsPartialDict({"host": host, "port": port, "socket_timeout": 1.0})
                for host, port in nodes
            ]

    @pytest.mark.connected()
    async def test_stop_closes_master_and_sentinel_connections(self, queue: str) -> None:
        host, port = SENTINELS[0]
        publisher = f"{queue}.publisher"
        async with (
            Redis(host=host, port=port) as sentinel,
            Redis(host="127.0.0.1", port=6380) as master,
        ):
            async with self.get_broker(
                url="redis://127.0.0.1:1",
                db=1,
                client_name=publisher,
                sentinel_kwargs={"client_name": queue},
            ) as broker:
                client = await broker.connect()
                assert await client.client_info() == IsPartialDict({
                    "name": publisher,
                    "db": 1,
                    "laddr": "127.0.0.1:6380",
                })
                assert publisher in {c["name"] for c in await master.client_list()}
                assert queue in {c["name"] for c in await sentinel.client_list()}

            with anyio.fail_after(self.timeout):
                for server, name in ((master, publisher), (sentinel, queue)):
                    while name in {c["name"] for c in await server.client_list()}:  # ruff: ignore[async-busy-wait]
                        await anyio.sleep(0.05)

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        ("nodes", "master"),
        (
            pytest.param(SENTINELS, "missing-master", id="unknown-master"),
            pytest.param((("127.0.0.1", 1),), MASTER_NAME, id="unavailable-sentinel"),
        ),
    )
    async def test_publish_requires_a_discovered_master(
        self, nodes: tuple[tuple[str, int], ...], master: str, queue: str
    ) -> None:
        async with self.get_broker(
            sentinels=nodes,
            sentinel_master_name=master,
            sentinel_kwargs={"retry": Retry(NoBackoff(), 0)},
        ) as broker:
            with pytest.raises(MasterNotFoundError, match=master):
                await broker.publish("message", list=queue)

    @pytest.mark.connected()
    async def test_restart_rediscovers_master(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(queue)
        for body in ("first", "second"):
            async with broker:
                await broker.start()
                await broker.publish(body, queue)
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                assert await message.decode() == body
            assert not await broker.ping()

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "role",
        (pytest.param("master", id="master"), pytest.param("sentinel", id="sentinel")),
    )
    async def test_restart_after_close_failure(self, role: str, queue: str) -> None:
        broker = self.get_broker()
        first = await broker.connect()
        assert await first.ping()
        pool = first.connection_pool
        assert isinstance(pool, SentinelConnectionPool)
        target = (
            pool
            if role == "master"
            else pool.sentinel_manager.sentinels[0].connection_pool
        )
        try:
            with (
                patch.object(
                    target, "disconnect", side_effect=RedisTimeoutError("timeout")
                ),
                pytest.raises(RedisTimeoutError),
            ):
                await broker.stop()
        finally:
            await target.disconnect()

        assert not await broker.ping()
        async with broker:
            await broker.start()
            await broker.publish("again", list=queue)
            client = await broker.connect()
            assert await client.lpop(queue) is not None
