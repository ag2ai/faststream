import asyncio
from typing import Any, Literal
from unittest.mock import MagicMock

import pytest
from typing_extensions import override

from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
    RabbitRouter,
)
from tests.brokers.base.address import AddressPublisherDeliveryTestcase

from .basic import RabbitMemoryTestcaseConfig, RabbitTestcaseConfig

EXCHANGE = RabbitExchange("address-tests", type=ExchangeType.TOPIC)


@pytest.mark.rabbit()
@pytest.mark.parametrize("prefix", ("logs.{tenant}.", "logs.{{tenant}}."))
@pytest.mark.parametrize(
    ("routing_key", "expected_key"),
    (("events", "events"), ("events{{version}}.{level}", "events{version}.*")),
)
def test_endpoint_routing_keeps_the_router_prefix_literal(
    prefix: str,
    routing_key: str,
    expected_key: str,
) -> None:
    """Fixes https://github.com/ag2ai/faststream/pull/3109."""
    broker = RabbitBroker()
    router = RabbitRouter(prefix=prefix)
    queue = RabbitQueue("events", routing_key=routing_key)
    subscriber = router.subscriber(queue)
    publisher = router.publisher(queue)
    broker.include_router(router)

    assert (subscriber.routing(), publisher.routing()) == (
        f"{prefix}{expected_key}",
        f"{prefix}{expected_key}",
    )


@pytest.mark.rabbit()
class TestEndpointAddresses:
    def test_properties_follow_nested_router_inclusion(self) -> None:
        router = RabbitRouter(prefix="inner.")
        queue = RabbitQueue("orders", routing_key="orders.created")
        exchange = RabbitExchange("events")
        subscriber = router.subscriber(queue, exchange)
        publisher = router.publisher(queue, exchange, routing_key="orders.created")

        assert (subscriber.queue.name, publisher.queue.name, publisher.routing_key) == (
            "inner.orders",
            "inner.orders",
            "inner.orders.created",
        )

        outer = RabbitRouter(prefix="outer.")
        outer.include_router(router)
        broker = RabbitBroker()
        broker.include_router(outer)

        assert (
            subscriber.queue.name,
            subscriber.queue.routing_key,
            publisher.queue.name,
            publisher.routing_key,
            subscriber.exchange.name,
            publisher.exchange.name,
        ) == (
            "outer.inner.orders",
            "outer.inner.orders.created",
            "outer.inner.orders",
            "outer.inner.orders.created",
            "events",
            "events",
        )

    @pytest.mark.parametrize(
        "endpoint_kind",
        (
            pytest.param("subscriber", id="subscriber"),
            pytest.param("publisher", id="publisher"),
        ),
    )
    def test_shared_queue_keeps_each_router_address(
        self, endpoint_kind: Literal["subscriber", "publisher"]
    ) -> None:
        queue = RabbitQueue("orders", routing_key="orders.created")
        endpoints = [
            getattr(router, endpoint_kind)(queue)
            for router in (RabbitRouter(prefix="left."), RabbitRouter(prefix="right."))
        ]

        assert [
            (endpoint.queue.name, endpoint.queue.routing_key, endpoint.routing())
            for endpoint in (*endpoints, *endpoints)
        ] == [
            ("left.orders", "left.orders.created", "left.orders.created"),
            ("right.orders", "right.orders.created", "right.orders.created"),
        ] * 2
        assert (queue.name, queue.routing_key) == ("orders", "orders.created")


class RabbitAddressDelivery(AddressPublisherDeliveryTestcase):
    """RabbitMQ addresses a message by routing key, over a topic exchange.

    The queue is named separately from the key it binds with, which is why every
    declaration here goes through `RabbitQueue` rather than a bare string.
    """

    @override
    def declare_subscriber(self, obj: Any, declaration: str, queue: str) -> Any:
        return obj.subscriber(RabbitQueue(queue, routing_key=declaration), EXCHANGE)

    @override
    def declare_publisher(self, obj: Any, declaration: str, queue: str) -> Any:
        return obj.publisher(routing_key=declaration, exchange=EXCHANGE)

    @override
    async def publish(self, broker: Any, address: str, message: str) -> None:
        await broker.publish(message, routing_key=address, exchange=EXCHANGE)

    # A router prefix decorates the queue name as well as the routing key, and
    # `pamqp`, the frame encoder under `aio-pika`, matches a queue name against
    # `^[a-zA-Z0-9-_.:@#,/ ]*$` before it will encode a Queue.Declare. A brace
    # fails that and raises `ValueError: Invalid value for queue` from inside the
    # encoder, at `start()`, naming no subscriber.
    #
    # The block is the client's, not the broker's: RabbitMQ stores any UTF-8 name
    # up to 255 bytes, and declares `probe{{v1}}.braces` without complaint. So
    # these two describe a subscriber FastStream cannot currently declare — which
    # is the deferred question about whether a prefix should reach a queue name at
    # all, and it is about every character pamqp rejects, not about braces.
    @pytest.mark.skip(reason="pamqp rejects a brace in a queue name, client-side")
    @override
    async def test_a_router_prefix_is_a_declaration_too(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None: ...

    @pytest.mark.skip(reason="pamqp rejects a brace in a queue name, client-side")
    @override
    async def test_a_router_prefix_reaches_both_ends_of_a_declaration(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None: ...


@pytest.mark.rabbit()
class TestAddressDelivery(RabbitMemoryTestcaseConfig, RabbitAddressDelivery):
    pass


@pytest.mark.connected()
@pytest.mark.rabbit()
class TestAddressDeliveryReal(RabbitTestcaseConfig, RabbitAddressDelivery):
    pass
