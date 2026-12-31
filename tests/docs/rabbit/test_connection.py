import pytest

from faststream.rabbit import TestApp, TestRabbitBroker


@pytest.mark.rabbit()
def test_url() -> None:
    from docs.docs_src.rabbit.connection.url import broker

    assert broker.specification.url == ["amqp://localhost:5672/my_vhost"]


@pytest.mark.rabbit()
def test_params() -> None:
    from docs.docs_src.rabbit.connection.params import broker

    assert broker.specification.url == ["amqp://rabbit.internal:5673/my_vhost"]


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_multiple_vhosts() -> None:
    from docs.docs_src.rabbit.connection.multiple_vhosts import (
        app,
        billing_broker,
        handle_order,
        orders_broker,
    )

    assert [orders_broker.specification.url, billing_broker.specification.url] == [
        ["amqp://localhost:5672/orders"],
        ["amqp://localhost:5672/billing"],
    ]

    async with TestRabbitBroker(orders_broker, billing_broker), TestApp(app):
        await orders_broker.publish("order-1", "order-created")

        handle_order.mock.assert_called_once_with("order-1")


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_pooled_publisher() -> None:
    from docs.docs_src.rabbit.connection.pooling import app, broker, generate_report

    async with TestRabbitBroker(broker), TestApp(app):
        await broker.publish("order-1", "orders")

        generate_report.mock.assert_called_once_with("order-1")


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_application_owned_pool() -> None:
    from docs.docs_src.rabbit.connection.provider import broker, main

    received: list[str] = []

    @broker.subscriber("reports")
    async def report(order_id: str) -> None:
        received.append(order_id)

    async with TestRabbitBroker(broker):
        await main()
    assert sorted(received) == ["A", "B"]


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_broker_pool() -> None:
    from docs.docs_src.rabbit.connection.default_pool import app, broker

    async with TestRabbitBroker(broker), TestApp(app):
        response = await broker.request("order-1", "orders", timeout=2)
        assert await response.decode() == "Processed order-1"
