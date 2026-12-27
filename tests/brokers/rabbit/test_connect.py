from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import anyio
import pytest
from aio_pika.pool import Pool

from faststream.exceptions import IncorrectState, SetupError
from faststream.rabbit import Channel, RabbitBroker
from faststream.rabbit.helpers.channel_manager import ChannelManagerImpl
from faststream.rabbit.helpers.state import PooledConnectionState
from faststream.security import SASLPlaintext
from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import RabbitTestcaseConfig


def _make_mock_connection() -> MagicMock:
    channel = MagicMock()
    channel.is_closed = False
    channel.close = AsyncMock()
    channel.set_qos = AsyncMock()

    connection = MagicMock()
    connection.is_closed = False
    connection.close = AsyncMock()
    connection.close_callbacks = MagicMock()
    connection.reconnect_callbacks = MagicMock()
    connection.channel = AsyncMock(return_value=channel)
    return connection


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_connect_uses_connection_pool_default_size_one() -> None:
    mock_conn = _make_mock_connection()
    on_close = MagicMock()
    on_reconnected = MagicMock()
    broker = RabbitBroker(on_close=[on_close], on_reconnected=[on_reconnected])

    with patch(
        "faststream.rabbit.broker.broker.connect_robust",
        new=AsyncMock(return_value=mock_conn),
    ) as connect_mock:
        connection = await broker.connect()

        assert connection is mock_conn
        assert isinstance(broker._connection_pool, Pool)
        assert broker._max_connections == 1
        connect_mock.assert_awaited_once()
        mock_conn.close_callbacks.add.assert_called_once_with(on_close)
        mock_conn.reconnect_callbacks.add.assert_called_once_with(on_reconnected)
        mock_conn.channel.assert_awaited_once()

        await broker.stop()
        assert broker._connection_pool is None
        assert broker._connection is None
        mock_conn.close.assert_awaited_once()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_connect_custom_pool_size_and_channel_manager() -> None:
    connections = [_make_mock_connection() for _ in range(2)]
    broker = RabbitBroker(max_connections=2)

    with patch(
        "faststream.rabbit.broker.broker.connect_robust",
        new=AsyncMock(side_effect=connections),
    ):
        await broker.connect()
        assert isinstance(broker._connection_pool, Pool)
        assert broker._max_connections == 2

        cm = ChannelManagerImpl()
        cm.connect(broker._connection_pool)
        ch = await cm.get_channel(Channel(prefetch_count=5))
        mock_channel: Any = connections[0].channel.return_value
        mock_channel.set_qos.assert_awaited_once_with(prefetch_count=5, global_=False)
        assert ch is mock_channel

        await broker.stop()
        connections[0].close.assert_awaited_once()


@pytest.mark.rabbit()
def test_invalid_max_connections_raises_setup_error() -> None:
    with pytest.raises(SetupError, match="max_connections"):
        RabbitBroker(max_connections=0)


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_concurrent_max_connections_two_acquisition() -> None:
    connections = [_make_mock_connection() for _ in range(2)]
    broker = RabbitBroker(max_connections=2)

    with patch(
        "faststream.rabbit.broker.broker.connect_robust",
        new=AsyncMock(side_effect=connections),
    ) as connect_mock:
        await broker.connect()
        assert broker._connection_pool is not None

        acquired: list[Any] = []
        both_acquired = anyio.Event()

        async def acquire_conn() -> None:
            assert broker._connection_pool is not None
            async with broker._connection_pool.acquire() as conn:
                acquired.append(conn)
                if len(acquired) == 2:
                    both_acquired.set()
                await both_acquired.wait()

        async with anyio.create_task_group() as tg:
            tg.start_soon(acquire_conn)
            tg.start_soon(acquire_conn)

        assert connect_mock.await_count == 2
        assert set(acquired) == set(connections)

        await broker.stop()
        connections[0].close.assert_awaited_once()
        connections[1].close.assert_awaited_once()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_connect_with_max_connections_none() -> None:
    mock_conn = _make_mock_connection()
    broker = RabbitBroker(max_connections=None)

    with (
        patch(
            "faststream.rabbit.broker.broker.connect_robust",
            new=AsyncMock(return_value=mock_conn),
        ),
        patch(
            "faststream.rabbit.broker.broker.Pool",
            wraps=Pool,
        ) as pool_cls,
    ):
        connection = await broker.connect()

        assert connection is mock_conn
        assert isinstance(broker._connection_pool, Pool)
        assert broker._max_connections is None
        pool_cls.assert_called_once_with(broker._create_connection, max_size=None)

        await broker.stop()
        mock_conn.close.assert_awaited_once()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_connect_get_channel_failure_closes_and_resets_pool() -> None:
    mock_conn = _make_mock_connection()
    mock_conn.channel = AsyncMock(side_effect=RuntimeError("channel failed"))
    broker = RabbitBroker()

    with (
        patch(
            "faststream.rabbit.broker.broker.connect_robust",
            new=AsyncMock(return_value=mock_conn),
        ),
        pytest.raises(RuntimeError, match="channel failed"),
    ):
        await broker.connect()

    assert broker._connection_pool is None
    assert broker._connection is None
    mock_conn.close.assert_awaited_once()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_pooled_connection_state_connection_raises_incorrect_state() -> None:
    pool: Pool[Any] = Pool(AsyncMock(), max_size=1)
    state = PooledConnectionState(pool)

    with pytest.raises(IncorrectState, match="acquire"):
        _ = state.connection


@pytest.mark.connected()
@pytest.mark.rabbit()
class TestConnection(RabbitTestcaseConfig, BrokerConnectionTestcase):
    @pytest.mark.asyncio()
    async def test_connect_handover_config_to_init(self) -> None:
        broker = self.get_broker(
            security=SASLPlaintext(
                username="guest",
                password="guest",  # pragma: allowlist secret
            ),
        )
        connection = await broker.connect()
        assert not connection.is_closed
        await broker.stop()
