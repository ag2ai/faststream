from typing import Any
from unittest.mock import patch

import pytest

from faststream.exceptions import IncorrectState
from faststream.redis import RedisClusterBroker
from faststream.redis.configs.state import RedisClusterConnectionState
from tests.brokers.base.connection import BrokerConnectionTestcase

from .settings import SettingsCluster


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestConnection(BrokerConnectionTestcase):
    broker = RedisClusterBroker

    def get_broker_args(self, settings: SettingsCluster) -> dict[str, Any]:
        return {"url": settings.url, "startup_nodes": settings.startup_nodes}

    @pytest.mark.connected()
    async def test_connect(self, settings: SettingsCluster) -> None:
        await super().test_connect(settings)

    @pytest.mark.connected()
    async def test_init_connect_by_raw_data(self, settings: SettingsCluster) -> None:
        async with RedisClusterBroker(
            "redis://127.0.0.1:63791", host=settings.host, port=settings.port
        ) as broker:
            assert await self.ping(broker)

    @pytest.mark.connected()
    async def test_restart_reopens_pubsub(
        self, settings: SettingsCluster, queue: str
    ) -> None:
        broker = RedisClusterBroker(settings.url)
        subscriber = broker.subscriber(queue)
        async with broker:
            await broker.start()
            await broker.publish("first", queue)
            message = await subscriber.get_one(timeout=3)
            assert message is not None
            assert await message.decode() == "first"

        assert not await broker.ping()

        async with broker:
            await broker.start()
            await broker.publish("second", queue)
            message = await subscriber.get_one(timeout=3)
            assert message is not None
            assert await message.decode() == "second"

        assert not await broker.ping()

    async def test_disconnect_before_connect(self) -> None:
        state = RedisClusterConnectionState()
        await state.disconnect()
        assert not state
        with pytest.raises(IncorrectState):
            _ = state.client

    async def test_stop_releases_pubsub_resources(self) -> None:
        broker = RedisClusterBroker()
        state = broker.config.broker_config.connection
        assert isinstance(state, RedisClusterConnectionState)
        with patch("faststream.redis.configs.state.SyncRC") as sync_client:
            async with broker:
                await broker.publish("first", channel="updates")
                await broker.publish("second", channel="updates")
                sync_client.assert_called_once()
                assert sync_client.return_value.publish.call_count == 2
                pool = state._thread_pool
                assert pool is not None

            with pytest.raises(RuntimeError, match="after shutdown"):
                pool.submit(str)

            async with broker:
                await broker.publish("third", channel="updates")
                assert sync_client.call_count == 2
