import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import Mock

import aio_pika
import anyio
import pytest
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from faststream.exceptions import IncorrectState, SetupError
from faststream.rabbit import (
    Channel,
    Connection,
    ConnectionPool,
    RabbitExchange,
    RabbitQueue,
)
from tests.brokers.rabbit.basic import RabbitTestcaseConfig


@pytest.mark.rabbit()
class TestPoolSettings:
    @pytest.mark.parametrize(
        "size",
        (
            pytest.param(0, id="zero"),
            pytest.param(-1, id="negative"),
            pytest.param(False, id="boolean"),
            pytest.param(1.5, id="fractional"),
        ),
    )
    def test_invalid_pool_size(self, size: Any) -> None:
        with pytest.raises(SetupError, match="max_size"):
            ConnectionPool(max_size=size)


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestConnectionSharing(RabbitTestcaseConfig):
    @pytest.mark.parametrize(
        "pooled", (pytest.param(False, id="shared"), pytest.param(True, id="pooled"))
    )
    async def test_concurrent_publications(
        self,
        queue: str,
        monkeypatch: pytest.MonkeyPatch,
        *,
        pooled: bool,
    ) -> None:
        source = ConnectionPool(max_size=2) if pooled else Connection()
        closed = Mock()
        broker = self.get_broker(on_close=[closed])
        exchange = RabbitExchange(queue, auto_delete=True)
        first = broker.publisher(queue, exchange, connection=source)
        second = broker.publisher(queue, exchange, connection=source)
        channels: list[aio_pika.abc.AbstractChannel] = []
        both = asyncio.Event()
        publish = aio_pika.RobustExchange.publish

        async def hold(
            self: aio_pika.RobustExchange,
            *args: Any,
            **kwargs: Any,
        ) -> Any:
            channels.append(self.channel)
            if len(channels) == 2:
                both.set()
            await both.wait()
            return await publish(self, *args, **kwargs)

        monkeypatch.setattr(aio_pika.RobustExchange, "publish", hold)
        async with broker:
            primary = await broker.connect()
            declared = await broker.declare_exchange(exchange)
            target = await broker.declare_queue(RabbitQueue(queue, exclusive=True))
            await target.bind(declared, routing_key=queue)
            with anyio.fail_after(5):
                await asyncio.gather(first.publish("a"), second.publish("b"))
            assert (channels[0] is not channels[1]) is pooled
            assert declared.channel not in channels
            assert await broker.connect() is primary

        assert closed.call_count == (3 if pooled else 2)

    async def test_failed_channel_setup_releases_primary(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        closed = Mock()
        broker = self.get_broker(
            default_channel=Channel(prefetch_count=1), on_close=[closed]
        )

        async def fail_qos(*args: Any, **kwargs: Any) -> None:
            msg = "QoS failed"
            raise RuntimeError(msg)

        with monkeypatch.context() as patch:
            patch.setattr(aio_pika.RobustChannel, "set_qos", fail_qos)
            with pytest.raises(RuntimeError, match="QoS failed"):
                await broker.connect()

        closed.assert_called_once()
        async with broker:
            assert await broker.ping(timeout=1)
        assert closed.call_count == 2

    async def test_independent_connections_open_concurrently(
        self,
        queue: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        broker = self.get_broker()
        connect = aio_pika.RobustConnection.connect
        both = asyncio.Event()
        started = 0

        async def open_connection(
            connection: aio_pika.RobustConnection, **kwargs: Any
        ) -> None:
            nonlocal started
            started += 1
            if started == 2:
                both.set()
            await both.wait()
            await connect(connection, **kwargs)

        async with broker:
            await broker.declare_queue(RabbitQueue(queue, exclusive=True))
            monkeypatch.setattr(aio_pika.RobustConnection, "connect", open_connection)
            with anyio.fail_after(5):
                await asyncio.gather(
                    broker.publish("a", queue, connection=Connection()),
                    broker.publish("b", queue, connection=Connection()),
                )
            assert started == 2


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestConnectionLifecycle(RabbitTestcaseConfig):
    async def test_cancelled_connect_stops_reconnecting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def blocked(*args: Any, **kwargs: Any) -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        monkeypatch.setattr(aio_pika.Connection, "connect", blocked)
        broker = self.get_broker(connection=ConnectionPool(max_size=1, fail_fast=False))
        with anyio.fail_after(self.timeout):
            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(broker.connect)
                await started.wait()
                tasks.cancel_scope.cancel()
            await broker.stop()
            assert stopped.is_set()

    async def test_concurrent_stop_closes_each_connection_once(self, queue: str) -> None:
        closed = Mock()
        broker = self.get_broker(
            on_close=[closed], publisher_connection=ConnectionPool(max_size=1)
        )
        async with broker:
            await broker.declare_queue(RabbitQueue(queue, exclusive=True))
            await broker.publish("a", queue)
            await asyncio.gather(broker.stop(), broker.stop())
            assert closed.call_count == 2
            assert (
                closed.call_args_list[0].args[0] is not closed.call_args_list[1].args[0]
            )

    async def test_shared_settings_across_restarts(self, queue: str) -> None:
        closed = Mock()
        shared = Connection()
        broker = self.get_broker(
            on_close=[closed],
            subscriber_connection=shared,
            publisher_connection=shared,
        )
        broker.subscriber(RabbitQueue(queue, exclusive=True))
        for _ in range(2):
            async with broker:
                await broker.start()
                await broker.publish("reuse", queue)
                await broker.publish("dedicated", queue, connection=Connection())
                assert not closed.called
            assert closed.call_count == 3
            closed.reset_mock()

    async def test_start_failure_closes_owned_connections(self, queue: str) -> None:
        closed = Mock()
        broker = self.get_broker(on_close=[closed])
        broker.subscriber(RabbitQueue(queue, exclusive=True), connection=Connection())

        async def failed() -> aio_pika.RobustConnection:
            raise ConnectionError

        async with Pool[aio_pika.RobustConnection](failed, max_size=1) as pool:
            broker.publisher(queue, exchange=queue, connection=pool)
            with pytest.raises(ConnectionError):
                await broker.start()
            assert closed.call_count == 2
            assert not pool.is_closed

    async def test_failed_start_preserves_existing_connection(self, queue: str) -> None:
        broker = self.get_broker()

        async def failed() -> AbstractRobustConnection:
            raise ConnectionError

        async with Pool[AbstractRobustConnection](failed, max_size=1) as pool, broker:
            primary = await broker.connect()
            broker.publisher(queue, exchange=queue, connection=pool)
            with pytest.raises(ConnectionError):
                await broker.start()
            assert not primary.is_closed
            assert await broker.connect() is primary


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestExternalConnections(RabbitTestcaseConfig):
    async def test_cancelled_publish_exits_provider(
        self,
        queue: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        publishing = anyio.Event()
        released = anyio.Event()

        class Provider:
            @asynccontextmanager
            async def acquire(self) -> AsyncGenerator[AbstractRobustConnection, None]:
                try:
                    yield connection
                finally:
                    released.set()

        async def blocked(*args: Any, **kwargs: Any) -> None:
            publishing.set()
            await anyio.sleep_forever()

        monkeypatch.setattr(aio_pika.RobustExchange, "publish", blocked)
        connection = await aio_pika.connect_robust()
        broker = self.get_broker(publisher_connection=Provider())
        async with connection, broker:
            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(broker.publish, "a", queue)
                await publishing.wait()
                tasks.cancel_scope.cancel()
            assert released.is_set()
            assert not connection.is_closed

    async def test_external_pool_ownership(self, queue: str) -> None:
        async with Pool[AbstractRobustConnection](
            aio_pika.connect_robust, max_size=1
        ) as pool:
            broker = self.get_broker(publisher_connection=pool)
            publisher = broker.publisher(queue)
            async with broker:
                await broker.declare_queue(RabbitQueue(queue, exclusive=True))
                async with pool.acquire():
                    with anyio.fail_after(2):
                        await broker.start()
                await publisher.publish("a")
            async with pool.acquire() as connection:
                assert not connection.is_closed

    async def test_shutdown_releases_pool_waiters(self, queue: str) -> None:
        entered = asyncio.Event()

        async def blocked() -> aio_pika.RobustConnection:
            entered.set()
            await anyio.sleep_forever()
            raise AssertionError

        async with Pool[aio_pika.RobustConnection](blocked, max_size=1) as pool:
            broker = self.get_broker(publisher_connection=pool, graceful_timeout=0)
            async with broker:
                pending = asyncio.create_task(broker.publish("a", queue))
                await entered.wait()
            with pytest.raises(IncorrectState, match="stopped"):
                await pending


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestConnectionOptions(RabbitTestcaseConfig):
    async def test_reconnect_settings_from_url(self) -> None:
        broker = self.get_broker(
            url="amqp://localhost/?fail_fast=0&reconnect_interval=12",
        )
        async with broker:
            connection = await broker.connect()
            assert connection.fail_fast is False
            assert connection.reconnect_interval == 12

    async def test_connection_overrides_are_local(
        self, queue: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        opened: list[tuple[str, str, float, bool, float | None]] = []
        connect = aio_pika.RobustConnection.connect

        async def record(
            self: aio_pika.RobustConnection, timeout: float | None = None
        ) -> None:
            await connect(self, timeout=timeout)
            opened.append((
                self.url.query["name"],
                self.url.query["heartbeat"],
                self.reconnect_interval,
                self.fail_fast,
                timeout,
            ))

        monkeypatch.setattr(aio_pika.RobustConnection, "connect", record)
        broker = self.get_broker(
            url="amqp://localhost/?name=base&heartbeat=30&fail_fast=0&reconnect_interval=12",
            timeout=8,
            fail_fast=True,
            reconnect_interval=5,
        )
        dedicated = Connection(name="orders & returns", heartbeat=0, timeout=None)
        pool = ConnectionPool(
            max_size=2,
            name="reports",
            heartbeat=15,
            timeout=3,
            reconnect_interval=0.5,
            fail_fast=False,
        )
        async with broker:
            await broker.declare_queue(RabbitQueue(queue, exclusive=True))
            await broker.publish("one", queue, connection=dedicated)
            await broker.publish("two", queue, connection=pool)
            await broker.publish("three", queue, connection=Connection())

        assert opened == [
            ("base", "30", 5, True, 8),
            ("orders & returns", "0", 5, True, None),
            ("reports", "15", 0.5, False, 3),
            ("base", "30", 5, True, 8),
        ]

    async def test_broker_pool_applies_options_to_every_connection(self) -> None:
        broker = self.get_broker(
            url="amqp://localhost/?heartbeat=25",
            connection=ConnectionPool(max_size=2, name="workers"),
        )
        async with broker:
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            async with pool.acquire() as first, pool.acquire() as second:
                assert first is not second
                for connection in (first, second):
                    assert connection.url.query["name"] == "workers"
                    assert connection.url.query["heartbeat"] == "25"
