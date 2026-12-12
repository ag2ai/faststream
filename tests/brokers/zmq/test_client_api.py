import asyncio

import pytest

from faststream.exceptions import FeatureNotSupportedException, IncorrectState
from faststream.zmq import ZMQBroker

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


async def test_client_manual_receive_and_destination_override() -> None:
    broker = ZMQBroker(
        endpoint_aliases={"a": "inproc://client-a", "b": "inproc://client-b"}
    )
    receiver = broker.subscriber("a")
    publisher = broker.publisher("b")
    with pytest.raises(IncorrectState):
        await broker.publish("disconnected", "a")
    try:
        async with broker:
            assert await receiver.get_one(timeout=0.01) is None
            await publisher.publish("hello", endpoint="a")
            iterator = receiver.__aiter__()
            message = await asyncio.wait_for(anext(iterator), 1)
            assert (await message.decode(), message.headers) == (
                "hello",
                {},
            )
            with pytest.raises(FeatureNotSupportedException):
                await publisher.request("unsupported", "a")
    finally:
        await broker.stop()
