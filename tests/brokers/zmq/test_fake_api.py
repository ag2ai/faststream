import pytest

from faststream.exceptions import SetupError
from faststream.zmq import TestZMQBroker, ZMQBroker

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


async def test_publisher_without_declared_receiver_and_unsupported_rpc() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://fake-publisher"})
    publisher = broker.publisher("a")
    async with TestZMQBroker(broker) as client:
        await publisher.publish("hello")
        publisher.mock.assert_called_once_with("hello")
        with pytest.raises(SetupError):
            await client.request("unsupported", "a")
