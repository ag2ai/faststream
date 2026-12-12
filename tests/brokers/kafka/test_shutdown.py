import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from faststream._internal._compat import ExceptionGroup
from faststream.kafka import KafkaBroker


@pytest.mark.kafka()
@pytest.mark.asyncio()
@pytest.mark.parametrize("use_context_manager", (False, True))
async def test_shutdown_disconnects_after_subscriber_failure(
    use_context_manager: bool,
) -> None:
    broker = KafkaBroker()
    failing = broker.subscriber("failing")
    healthy = broker.subscriber("healthy")
    subscriber_error = RuntimeError("subscriber stop failed")
    old_connection = object()
    new_connection = object()
    config = broker.config.broker_config

    with (
        patch.object(broker, "_connect", AsyncMock(return_value=old_connection)),
        patch.object(failing, "stop", AsyncMock(side_effect=subscriber_error)),
        patch.object(healthy, "stop", AsyncMock()) as stop_healthy,
        patch.object(type(config.admin), "disconnect", AsyncMock()) as stop_admin,
        patch.object(type(config.producer), "disconnect", AsyncMock()) as stop_producer,
    ):
        if use_context_manager:
            with pytest.raises(ExceptionGroup) as exc:
                async with broker:
                    pass
        else:
            await broker.connect()
            with pytest.raises(ExceptionGroup) as exc:
                await broker.stop()

    assert exc.value.exceptions == (subscriber_error,)
    stop_healthy.assert_awaited_once()
    stop_admin.assert_awaited_once()
    stop_producer.assert_awaited_once()

    with patch.object(
        broker, "_connect", AsyncMock(return_value=new_connection)
    ) as reconnect:
        assert await broker.connect() is new_connection
        reconnect.assert_awaited_once()


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_shutdown_chains_subscriber_error_when_disconnect_fails() -> None:
    broker = KafkaBroker()
    subscriber = broker.subscriber("events")
    subscriber_error = RuntimeError("subscriber stop failed")
    disconnect_error = RuntimeError("disconnect failed")
    new_connection = object()

    with (
        patch.object(
            broker, "_connect", AsyncMock(side_effect=[object(), new_connection])
        ),
        patch.object(subscriber, "stop", AsyncMock(side_effect=subscriber_error)),
        patch.object(
            type(broker.config.broker_config.admin),
            "disconnect",
            AsyncMock(side_effect=disconnect_error),
        ) as disconnect,
    ):
        await broker.connect()
        with pytest.raises(RuntimeError) as exc:
            await broker.stop()
        assert await broker.connect() is new_connection

    disconnect.assert_awaited_once()
    assert exc.value is disconnect_error
    stop_error = exc.value.__context__
    assert isinstance(stop_error, ExceptionGroup)
    assert stop_error.exceptions == (subscriber_error,)


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_restart_reconnects_after_producer_disconnect_fails() -> None:
    broker = KafkaBroker()
    config = broker.config.broker_config
    error = RuntimeError("producer stop failed")

    with (
        patch("faststream.kafka.configs.broker.aiokafka.AIOKafkaProducer"),
        patch.object(type(config.admin), "connect", AsyncMock()) as connect_admin,
        patch.object(type(config.producer), "connect", AsyncMock()) as connect_producer,
        patch.object(type(config.admin), "disconnect", AsyncMock()) as stop_admin,
        patch.object(type(config.producer), "disconnect", AsyncMock(side_effect=error)),
    ):
        await broker.start()
        with pytest.raises(RuntimeError) as exc:
            await broker.stop()
        assert exc.value is error
        stop_admin.assert_awaited_once()

        await broker.start()
        assert connect_admin.await_count == 2
        assert connect_producer.await_count == 2


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_shutdown_disconnects_when_stop_task_is_cancelled() -> None:
    broker = KafkaBroker()
    subscriber = broker.subscriber("events")
    stopping = asyncio.Event()
    config = broker.config.broker_config

    async def stop_subscriber() -> None:
        stopping.set()
        await asyncio.Future()

    async def disconnect_admin() -> None:
        await asyncio.sleep(0)

    with (
        patch.object(broker, "_connect", AsyncMock(return_value=object())),
        patch.object(subscriber, "stop", AsyncMock(side_effect=stop_subscriber)),
        patch.object(
            type(config.admin), "disconnect", AsyncMock(side_effect=disconnect_admin)
        ) as stop_admin,
        patch.object(type(config.producer), "disconnect", AsyncMock()) as stop_producer,
    ):
        await broker.connect()
        stop = asyncio.create_task(broker.stop())
        await stopping.wait()
        stop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stop

    stop_admin.assert_awaited_once()
    stop_producer.assert_awaited_once()
