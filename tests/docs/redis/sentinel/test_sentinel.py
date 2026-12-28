import pytest
from fastapi.testclient import TestClient

from faststream.redis import TestApp, TestRedisBroker

pytestmark = [pytest.mark.redis_sentinel(), pytest.mark.asyncio()]


async def test_broker() -> None:
    from docs.docs_src.redis.sentinel.broker import app, broker, handle

    async with TestRedisBroker(broker), TestApp(app):
        handle.mock.assert_called_once_with("order-123")


async def test_router() -> None:
    from docs.docs_src.redis.sentinel.router import app, handle, router

    async with TestRedisBroker(router.broker) as broker:
        with TestClient(app):
            await broker.publish("order-123", "orders")
            handle.mock.assert_called_once_with("order-123")
