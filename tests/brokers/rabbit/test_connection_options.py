from typing import Any
from unittest.mock import patch

import pytest
from aio_pika import connect_robust
from aio_pika.pool import Pool

from faststream.exceptions import SetupError
from faststream.rabbit import (
    Channel,
    Connection,
    ConnectionPool,
    RabbitBroker,
    RabbitExchange,
    RabbitPublisher,
    RabbitQueue,
    RabbitRoute,
    RabbitRouter,
    TestRabbitBroker,
)
from faststream.rabbit.fastapi import RabbitRouter as FastAPIRouter
from faststream.rabbit.publisher import RabbitPublisher as Publisher
from faststream.rabbit.subscriber import RabbitSubscriber


@pytest.mark.rabbit()
class TestConnectionOptions:
    def test_nested_router_inherits_nearest_defaults(self, queue: str) -> None:
        publisher_pool = ConnectionPool(max_size=2)
        consumer = Connection()
        inner = RabbitRouter()
        publisher = inner.publisher(queue)
        subscriber = inner.subscriber(queue)
        outer = RabbitRouter(publisher_connection=publisher_pool)
        outer.include_router(inner, prefix="inner.")
        broker = RabbitBroker(
            publisher_connection=Connection(),
            subscriber_connection=consumer,
        )
        broker.include_router(outer)

        assert (publisher.connection, subscriber.connection) == (publisher_pool, consumer)

    def test_delayed_endpoints_override_router(self, queue: str) -> None:
        publish = Connection()
        consume = Connection()
        channel = Channel(publisher_confirms=False)

        def handle(msg: str) -> str:
            return msg

        router = RabbitRouter(
            publisher_connection=Connection(),
            subscriber_connection=Connection(),
            handlers=[
                RabbitRoute(
                    handle,
                    queue,
                    connection=consume,
                    publishers=[
                        RabbitPublisher(queue, connection=publish, channel=channel),
                    ],
                ),
            ],
        )

        (publisher,) = router.publishers
        (subscriber,) = router.subscribers
        assert isinstance(publisher, Publisher)
        assert isinstance(subscriber, RabbitSubscriber)
        assert (publisher.connection, publisher.channel, subscriber.connection) == (
            publish,
            channel,
            consume,
        )

    def test_fastapi_router_forwards_defaults_and_overrides(self, queue: str) -> None:
        pool = ConnectionPool(max_size=2)
        consumer = Connection()
        override = Connection()
        router = FastAPIRouter(publisher_connection=pool, subscriber_connection=consumer)
        assert (
            router.publisher(queue).connection,
            router.subscriber(queue).connection,
            router.publisher(queue, connection=override).connection,
            router.subscriber(queue, connection=override).connection,
        ) == (pool, consumer, override, override)

    def test_fastapi_router_forwards_broker_pool(self) -> None:
        pool = ConnectionPool(max_size=3)
        assert FastAPIRouter(connection=pool).broker.config.connection is pool

    def test_invalid_broker_pool(self) -> None:
        invalid: Any = Connection()
        with pytest.raises(SetupError, match="ConnectionPool"):
            RabbitBroker(connection=invalid)

    def test_subscriber_pool_overrides(self, queue: str) -> None:
        first = ConnectionPool(max_size=2)
        second = ConnectionPool(max_size=3)
        router = RabbitRouter(subscriber_connection=second)
        broker = RabbitBroker(subscriber_connection=first, routers=[router])
        assert broker.subscriber(queue).connection is first
        assert router.subscriber(queue).connection is second
        assert router.subscriber(queue, connection=first).connection is first
        api = FastAPIRouter(subscriber_connection=first)
        assert api.subscriber(queue).connection is first
        assert api.subscriber(queue, connection=second).connection is second

    @pytest.mark.asyncio()
    async def test_subscribers_reject_external_providers(self, queue: str) -> None:
        async with Pool[Any](connect_robust) as external:
            pool: Any = external
            with pytest.raises(SetupError, match="Connection or ConnectionPool"):
                RabbitBroker(subscriber_connection=pool)
            with pytest.raises(SetupError, match="Connection or ConnectionPool"):
                RabbitRouter(subscriber_connection=pool)
            with pytest.raises(SetupError, match="Connection or ConnectionPool"):
                RabbitBroker().subscriber(queue, connection=pool)

    @pytest.mark.asyncio()
    async def test_call_overrides_are_local(self, queue: str) -> None:
        pool = ConnectionPool(max_size=2)
        channel = Channel(publisher_confirms=False)
        override = Connection()
        custom = Channel()
        broker = RabbitBroker(publisher_connection=pool)
        publisher = broker.publisher(queue, channel=channel)
        with patch.object(type(broker.config.producer), "publish") as publish:
            await publisher.publish("a", connection=override, channel=custom)
            await publisher.publish("primary", connection=None, channel=None)
            await publisher.publish("b")
            await broker.publish("c", queue)
            await broker.publish("primary", queue, connection=None)
        assert [
            (call.args[0].connection, call.args[0].channel)
            for call in publish.await_args_list
        ] == [
            (override, custom),
            (None, None),
            (pool, channel),
            (pool, None),
            (None, None),
        ]

    def test_explicit_none_selects_primary(self, queue: str) -> None:
        broker = RabbitBroker(
            publisher_connection=ConnectionPool(max_size=1),
            subscriber_connection=Connection(),
        )
        router = RabbitRouter(publisher_connection=None, subscriber_connection=None)
        broker.include_router(router)
        assert (
            router.publisher(queue).connection,
            router.subscriber(queue).connection,
            broker.publisher(queue, connection=None).connection,
            broker.subscriber(queue, connection=None).connection,
        ) == (None, None, None, None)

    def test_publisher_follows_reparented_routers(self, queue: str) -> None:
        inner = RabbitRouter()
        publisher = inner.publisher(queue)
        outer = RabbitRouter(routers=[inner])
        first = Connection()
        second = ConnectionPool(max_size=2)
        assert publisher.connection is None
        RabbitBroker(routers=[outer], publisher_connection=first)
        assert publisher.connection is first
        RabbitBroker(routers=[outer], publisher_connection=second)
        assert publisher.connection is second
        outer.config.reset()
        assert publisher.connection is None

    @pytest.mark.asyncio()
    async def test_pool_declarations_in_memory(self, queue: str) -> None:
        broker = RabbitBroker(connection=ConnectionPool(max_size=1))
        async with TestRabbitBroker(broker):
            assert await broker.declare_exchange(RabbitExchange(queue)) is not None
            assert await broker.declare_queue(RabbitQueue(queue)) is not None
