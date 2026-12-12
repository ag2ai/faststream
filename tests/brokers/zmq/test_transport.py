import asyncio
from typing import Any
from uuid import uuid4

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import SetupError
from faststream.zmq import ZMQBroker

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


def endpoint_for(context: zmq.asyncio.Context, transport: str) -> str:
    if transport == "inproc":
        return f"inproc://{uuid4()}"
    socket = context.socket(zmq.PULL)
    try:
        port = socket.bind_to_random_port("tcp://127.0.0.1")
        return f"tcp://127.0.0.1:{port}"
    finally:
        socket.close(0)


@pytest.mark.parametrize("transport", ("tcp", "inproc"))
@pytest.mark.parametrize("body", ("hello", b"\xff\x00", {"name": "John", "user_id": 1}))
async def test_publish_subscribe(transport: str, body: Any) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    receiver = ZMQBroker(endpoint_aliases={"test": endpoint}, zmq_context=context)
    sender = ZMQBroker(endpoint_aliases={"test": endpoint}, zmq_context=context)
    received: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

    @receiver.subscriber("test")
    async def handle(message: Any) -> None:
        received.set_result(message)

    try:
        async with receiver, sender:
            await receiver.start()
            publisher = sender.publisher("test")
            await publisher.publish(body)
            assert await asyncio.wait_for(received, 2) == body
            assert await sender.ping()
        assert not context.closed
        assert not await sender.ping()
    finally:
        await receiver.stop()
        await sender.stop()
        context.term()


@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_native_peer(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(endpoint_aliases={"test": endpoint}, zmq_context=context)
    peer = context.socket(zmq.PUSH)
    subscriber = broker.subscriber("test")
    try:
        async with broker:
            await subscriber.start()
            peer.connect(endpoint)
            await peer.send_multipart([b'{"name":"John"}'])
            message = await subscriber.get_one(timeout=2)
            assert message is not None
            assert await message.decode() == {"name": "John"}
            with pytest.raises(SetupError, match="Conflicting ZeroMQ patterns"):
                await broker.request("bad", "test")
            with pytest.raises(SetupError):
                await broker.publish("bad", "missing")
    finally:
        await broker.stop()
        peer.close(0)
        context.term()


async def test_partial_start_and_restart() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://a"})
    broker.subscriber("a")
    broker.subscriber("unknown")
    with pytest.raises(SetupError):
        await broker.start()
    assert not await broker.ping()
    reusable = ZMQBroker(endpoint_aliases={"a": "inproc://a"})
    reusable.subscriber("a")
    for _ in range(2):
        await reusable.start()
        await reusable.start()
        await reusable.stop()
