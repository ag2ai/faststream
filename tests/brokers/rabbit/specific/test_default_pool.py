import asyncio
from unittest.mock import AsyncMock, Mock

import anyio
import pytest
from aio_pika import RobustChannel, RobustConnection
from aio_pika.pool import Pool
from dirty_equals import IsInstance

from faststream.rabbit import (
    Connection,
    ConnectionPool,
    RabbitExchange,
    RabbitQueue,
    RabbitRouter,
    annotations,
)
from faststream.rabbit.subscriber import RabbitSubscriber
from tests.brokers.rabbit.basic import RabbitTestcaseConfig


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestBrokerConnectionPool(RabbitTestcaseConfig):
    async def test_one_connection_serves_declarations_publish_and_ping(
        self, queue: str
    ) -> None:
        closed = Mock()
        broker = self.get_broker(connection=ConnectionPool(max_size=1), on_close=[closed])

        async with broker:
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            assert await broker.connect() is pool
            exchange = RabbitExchange(queue, auto_delete=True)
            declared = await broker.declare_exchange(exchange)
            target = await broker.declare_queue(RabbitQueue(queue, exclusive=True))
            async with pool.acquire():
                assert not await broker.ping(timeout=0.1)
                await target.bind(declared, routing_key=queue)
                with pytest.raises(TimeoutError):
                    await broker.publish("busy", queue, exchange, timeout=0.1)

            assert await broker.ping(timeout=self.timeout)
            await broker.publish("ready", queue, exchange, timeout=self.timeout)
            async with pool.acquire() as connection:
                message = await target.get(no_ack=True, timeout=self.timeout)
                assert message
                assert message.body == b"ready"

        assert pool.is_closed
        assert connection.is_closed
        closed.assert_called_once()
        assert not await broker.ping(timeout=self.timeout)

    async def test_subscriber_pins_injected_connection_until_stop(
        self, queue: str, event: asyncio.Event, mock: Mock
    ) -> None:
        broker = self.get_broker(
            apply_types=True,
            connection=ConnectionPool(max_size=1),
            publisher_connection=Connection(),
        )
        sub = broker.subscriber(RabbitQueue(queue, exclusive=True))

        @sub
        async def consume(
            msg: str, connection: annotations.Connection, channel: annotations.Channel
        ) -> None:
            mock(msg, connection, channel)
            event.set()

        async with broker:
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            await broker.start()
            assert not await broker.ping(timeout=0.1)
            await broker.publish("message", queue, timeout=self.timeout)
            with anyio.fail_after(self.timeout):
                await event.wait()
            await sub.stop()
            assert await broker.ping(timeout=self.timeout)
            async with pool.acquire() as expected:
                mock.assert_called_once_with(
                    "message", expected, IsInstance(RobustChannel)
                )

    async def test_request_uses_pool_with_dedicated_subscriber(self, queue: str) -> None:
        broker = self.get_broker(
            connection=ConnectionPool(max_size=1), subscriber_connection=Connection()
        )

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            return msg

        async with broker:
            await broker.start()
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            async with pool.acquire():
                with pytest.raises(TimeoutError):
                    await broker.request("busy", queue, timeout=0.1)
            result = await broker.request("ready", queue, timeout=self.timeout)
            assert await result.decode() == "ready"
            assert await broker.ping(timeout=self.timeout)

    async def test_shared_connection_returns_only_after_last_stop(
        self, queue: str
    ) -> None:
        broker = self.get_broker(connection=ConnectionPool(max_size=2))
        first, second, third, fourth = (
            broker.subscriber(RabbitQueue(f"{queue}-{i}", exclusive=True))
            for i in range(4)
        )
        async with broker:
            for subscriber in (first, second, third, fourth):
                await subscriber.start()
            await first.stop()
            await second.stop()
            assert not await broker.ping(timeout=0.1)
            await third.stop()
            assert await broker.ping(timeout=self.timeout)
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            async with pool.acquire():
                assert not await broker.ping(timeout=0.1)
                await fourth.stop()
                assert await broker.ping(timeout=self.timeout)

    @pytest.mark.parametrize(
        ("max_size", "assignments"),
        (
            pytest.param(2, [0, 1, 0, 1, 0], id="round-robin"),
            pytest.param(None, [0, 1, 2, 3, 4], id="unlimited"),
        ),
    )
    async def test_subscriber_connections(
        self, queue: str, max_size: int | None, assignments: list[int]
    ) -> None:
        pool = ConnectionPool(max_size=max_size)
        closed = Mock()
        broker = self.get_broker(
            apply_types=True, subscriber_connection=pool, on_close=[closed]
        )
        seen: list[annotations.Connection] = []

        async def consume(msg: str, connection: annotations.Connection) -> str:
            seen.append(connection)
            return msg

        queues = [f"{queue}-{i}" for i in range(5)]
        for name in queues:
            broker.subscriber(RabbitQueue(name, exclusive=True))(consume)

        async with broker:
            await broker.start()
            primary = await broker.connect()
            for started in broker.subscribers:
                assert isinstance(started, RabbitSubscriber)
                name = started.queue.name
                reply = await broker.request(name, name, timeout=self.timeout)
                assert await reply.decode() == name
            assert primary not in seen
            assert [seen.index(connection) for connection in seen] == assignments
        assert closed.call_count == 1 + len(set(assignments))

    @pytest.mark.parametrize(
        "max_size", (pytest.param(2, id="bounded"), pytest.param(None, id="unlimited"))
    )
    async def test_router_uses_pool_after_restart(
        self, queue: str, max_size: int | None
    ) -> None:
        router = RabbitRouter()
        exchange = RabbitExchange(queue, auto_delete=True)
        publisher = router.publisher(queue, exchange)

        @router.subscriber(RabbitQueue(queue, exclusive=True), exchange)
        async def echo(msg: str) -> str:
            return msg

        closed = Mock()
        broker = self.get_broker(
            connection=ConnectionPool(max_size=max_size),
            routers=[router],
            on_close=[closed],
        )
        for _ in range(2):
            async with broker:
                await broker.start()
                result = await publisher.request("hello", timeout=self.timeout)
                assert await result.decode() == "hello"
            assert closed.call_count == 2
            closed.reset_mock()

    async def test_ping_fails_when_pool_cannot_expand(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        broker = self.get_broker(connection=ConnectionPool(max_size=2))
        async with broker:
            pool = await broker.connect()
            assert isinstance(pool, Pool)
            async with pool.acquire():
                monkeypatch.setattr(
                    RobustConnection,
                    "connect",
                    AsyncMock(side_effect=ConnectionRefusedError),
                )
                assert not await broker.ping(timeout=self.timeout)
            assert await broker.ping(timeout=self.timeout)
