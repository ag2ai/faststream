import pytest

from faststream.nats import TestApp, TestNatsBroker


@pytest.mark.nats()
@pytest.mark.asyncio()
async def test_counter() -> None:
    from docs.docs_src.nats.js.counter import app, broker, handle

    async with TestNatsBroker(broker), TestApp(app):
        assert [call.args for call in handle.mock.call_args_list] == [
            ({"val": "1"},),
            ({"val": "3"},),
        ]
