from contextlib import suppress

import pytest
from nats.js.errors import NotFoundError

from faststream import TestApp
from faststream.nats import TestNatsBroker


@pytest.mark.connected()
@pytest.mark.asyncio()
@pytest.mark.nats()
async def test_basic() -> None:
    from docs.docs_src.nats.js.object import app, broker, handler

    async with TestNatsBroker(broker, with_real=True, connect_only=True) as br:
        with suppress(NotFoundError):
            await br.config.connection_state.stream.delete_object_store("example-bucket")
        async with TestApp(app):
            await handler.wait_call(3.0)
            handler.mock.assert_called_once_with("file.txt")
