import asyncio
from typing import Any
from unittest.mock import patch

import pytest
from aiokafka import AIOKafkaProducer

from faststream._internal._compat import ExceptionGroup
from faststream.kafka import KafkaBroker
from tests.brokers.base.connection import BrokerConnectionTestcase

from .settings import Settings


@pytest.mark.kafka()
@pytest.mark.connected()
class TestConnection(BrokerConnectionTestcase):
    broker = KafkaBroker

    def get_broker_args(self, settings: Settings) -> dict[str, Any]:
        return {"bootstrap_servers": settings.url}

    @pytest.mark.asyncio()
    async def test_disconnect_after_subscriber_failure(self, settings: Settings) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")
        config = broker.config.broker_config
        error = RuntimeError("subscriber stop failed")

        await broker.connect()
        with (
            patch.object(subscriber, "stop", side_effect=error),
            pytest.raises(ExceptionGroup) as exc,
        ):
            await broker.stop()

        assert exc.value.exceptions == (error,)
        assert config.admin.admin_client is None
        assert config.producer.closed

    @pytest.mark.asyncio()
    async def test_context_exit_after_subscriber_failure(
        self, settings: Settings
    ) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")
        config = broker.config.broker_config
        error = RuntimeError("subscriber stop failed")

        with (
            patch.object(subscriber, "stop", side_effect=error),
            pytest.raises(ExceptionGroup) as exc,
        ):
            async with broker:
                assert not config.producer.closed

        assert exc.value.exceptions == (error,)
        assert config.admin.admin_client is None
        assert config.producer.closed

    @pytest.mark.asyncio()
    async def test_disconnect_after_admin_close_failure(self, settings: Settings) -> None:
        broker = KafkaBroker(settings.url)
        config = broker.config.broker_config
        await broker.connect()
        client = config.admin_client
        close = client.close
        error = RuntimeError("admin close failed")

        async def close_then_fail() -> None:
            await close()
            raise error

        with (
            patch.object(client, "close", close_then_fail),
            pytest.raises(RuntimeError) as exc,
        ):
            await broker.stop()

        assert exc.value is error
        assert config.admin.admin_client is None
        assert config.producer.closed

    @pytest.mark.asyncio()
    async def test_reconnect_after_producer_stop_failure(
        self, settings: Settings
    ) -> None:
        broker = KafkaBroker(settings.url)
        config = broker.config.broker_config
        stop = AIOKafkaProducer.stop
        error = RuntimeError("producer stop failed")

        async def stop_then_fail(producer: AIOKafkaProducer) -> None:
            await stop(producer)
            raise error

        await broker.connect()
        with (
            patch.object(AIOKafkaProducer, "stop", stop_then_fail),
            pytest.raises(RuntimeError) as exc,
        ):
            await broker.stop()

        assert exc.value is error
        assert config.admin.admin_client is None
        assert not config.producer

        async with broker:
            assert await self.ping(broker)
            assert not config.producer.closed

    @pytest.mark.asyncio()
    async def test_subscriber_error_preserved_on_disconnect_failure(
        self, settings: Settings
    ) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")
        error = RuntimeError("subscriber stop failed")
        producer = broker.config.broker_config.producer

        with (
            patch.object(subscriber, "stop", side_effect=error),
            patch.object(
                type(producer),
                "disconnect",
                side_effect=RuntimeError("disconnect failed"),
            ),
            pytest.raises(RuntimeError, match="disconnect failed") as exc,
        ):
            await broker.stop()

        cause = exc.value.__context__
        assert isinstance(cause, ExceptionGroup)
        assert cause.exceptions == (error,)

    @pytest.mark.asyncio()
    async def test_disconnect_when_stop_is_cancelled(
        self, settings: Settings, event: asyncio.Event
    ) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")

        async def stop_subscriber() -> None:
            event.set()
            await asyncio.Future()

        await broker.connect()
        with patch.object(subscriber, "stop", stop_subscriber):
            stop = asyncio.create_task(broker.stop())
            await asyncio.wait_for(event.wait(), timeout=5)
            stop.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stop

        assert broker.config.broker_config.admin.admin_client is None
        assert broker.config.broker_config.producer.closed
