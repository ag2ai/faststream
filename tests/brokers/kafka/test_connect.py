import asyncio
from contextlib import nullcontext
from typing import Any
from unittest.mock import patch

import pytest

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
    @pytest.mark.parametrize(
        "use_context_manager",
        (pytest.param(False, id="stop"), pytest.param(True, id="context-exit")),
    )
    async def test_disconnect_after_subscriber_failure(
        self, settings: Settings, use_context_manager: bool
    ) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")
        config = broker.config.broker_config
        error = RuntimeError("subscriber stop failed")

        with patch.object(subscriber, "stop", side_effect=error):
            if use_context_manager:
                with pytest.raises(ExceptionGroup) as exc:
                    async with broker:
                        assert not config.producer.closed
            else:
                await broker.connect()
                with pytest.raises(ExceptionGroup) as exc:
                    await broker.stop()

        assert exc.value.exceptions == (error,)
        assert config.admin.admin_client is None
        assert config.producer.closed

        async with broker:
            assert await self.ping(broker)

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        "subscriber_fails",
        (
            pytest.param(False, id="producer-only"),
            pytest.param(True, id="subscriber-and-producer"),
        ),
    )
    async def test_restart_after_producer_disconnect_failure(
        self, settings: Settings, subscriber_fails: bool, queue: str
    ) -> None:
        broker = KafkaBroker(settings.url)
        config = broker.config.broker_config
        error = RuntimeError("producer stop failed")
        subscriber_error = RuntimeError("subscriber stop failed")

        await broker.start()
        try:
            with (
                patch.object(type(config.producer), "disconnect", side_effect=error),
                patch.object(
                    broker.subscriber(queue), "stop", side_effect=subscriber_error
                )
                if subscriber_fails
                else nullcontext(),
                pytest.raises(RuntimeError) as exc,
            ):
                await broker.stop()

            assert exc.value is error
            assert config.admin.admin_client is None
            if subscriber_fails:
                cause = exc.value.__context__
                assert isinstance(cause, ExceptionGroup)
                assert cause.exceptions == (subscriber_error,)
        finally:
            await config.producer.disconnect()

        try:
            await broker.start()
            assert await self.ping(broker)
            assert not config.producer.closed
        finally:
            await broker.stop()

    @pytest.mark.asyncio()
    async def test_disconnect_when_stop_is_cancelled(self, settings: Settings) -> None:
        broker = KafkaBroker(settings.url)
        subscriber = broker.subscriber("events")
        stopping = asyncio.Event()

        async def stop_subscriber() -> None:
            stopping.set()
            await asyncio.Future()

        await broker.connect()
        with patch.object(subscriber, "stop", stop_subscriber):
            stop = asyncio.create_task(broker.stop())
            await asyncio.wait_for(stopping.wait(), timeout=5)
            stop.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stop

        assert broker.config.broker_config.admin.admin_client is None
        assert broker.config.broker_config.producer.closed
