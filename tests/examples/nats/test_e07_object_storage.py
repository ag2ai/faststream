import pytest

from faststream import TestApp
from faststream.nats import TestNatsBroker


@pytest.mark.connected()
@pytest.mark.asyncio()
@pytest.mark.nats()
async def test_basic() -> None:
    from examples.nats.e07_object_storage import app, broker, handler

    async with TestNatsBroker(broker, with_real=True, connect_only=True), TestApp(app):
        await handler.wait_call(3.0)
        handler.mock.assert_called_once_with("file.txt")
