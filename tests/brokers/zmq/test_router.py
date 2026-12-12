import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
import zmq.asyncio

from faststream.zmq import PushPullRouter, TestZMQBroker, ZMQBroker, ZMQRoute
from faststream.zmq.annotations import Client, Context, Socket, ZMQMessage
from tests.brokers.zmq.test_transport import endpoint_for

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@asynccontextmanager
async def pipeline(mode: str, prefix: str) -> AsyncGenerator[None, None]:
    context = zmq.asyncio.Context()
    routes = {
        prefix + t: endpoint_for(context, "tcp" if mode == "tcp" else "inproc")
        for t in ("test-topic", "another-topic")
    }
    broker = ZMQBroker(endpoint_aliases=routes, zmq_context=context)
    incoming = PushPullRouter(prefix + "test-topic")
    outgoing = PushPullRouter(prefix + "another-topic")
    completed = asyncio.Event()

    @incoming.subscriber()
    @outgoing.publisher()
    async def handle(name: str, user_id: int) -> str:
        assert name == "John"
        assert user_id == 1
        return "Hi!"

    @outgoing.subscriber()
    async def handle_response(msg: str) -> None:
        assert msg == "Hi!"
        completed.set()

    broker.include_routers(incoming, outgoing)
    try:
        if mode == "fake":
            async with TestZMQBroker(broker) as client:
                await client.publish(
                    {"name": "John", "user_id": 1}, prefix + "test-topic"
                )
                handle.mock.assert_called_once_with({"name": "John", "user_id": 1})
                handle_response.mock.assert_called_once_with("Hi!")
                yield
        else:
            await broker.start()
            await broker.publish({"name": "John", "user_id": 1}, prefix + "test-topic")
            await asyncio.wait_for(completed.wait(), 2)
            yield
    finally:
        await broker.stop()
        context.term()


@pytest.mark.parametrize("prefix", ("", "prefix_"))
async def test_fake_pipeline(prefix: str) -> None:
    async with pipeline("fake", prefix):
        pass


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
@pytest.mark.parametrize("prefix", ("", "prefix_"))
async def test_real_pipeline(transport: str, prefix: str) -> None:
    async with pipeline(transport, prefix):
        pass


async def test_delayed_routes_and_multiple_brokers() -> None:
    received: list[str] = []

    async def handle(message: str) -> str:
        received.append(message)
        return message

    inner = PushPullRouter("p_out")
    outer = PushPullRouter(
        "p_in",
        handlers=[ZMQRoute(handle, publishers=[inner.publisher()])],
        routers=[inner],
    )
    routes = {t: f"inproc://{t}" for t in ("p_in", "p_out")}
    first = ZMQBroker(endpoint_aliases=routes, routers=[outer])
    second = ZMQBroker(endpoint_aliases=routes)

    @second.subscriber("p_out")
    async def output(message: str) -> None:
        received.append(message)

    async with TestZMQBroker(first, second) as (client, _):
        await client.publish("hello", "p_in")
        output.mock.assert_called_once_with("hello")
    assert received == ["hello", "hello"]


@pytest.mark.connected()
async def test_native_annotations() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://annotation"})
    done = asyncio.Event()

    @broker.subscriber("a")
    async def handle(
        body: str, client: Client, context: Context, socket: Socket, message: ZMQMessage
    ) -> None:
        assert (client.context, socket, body) == (
            context,
            message.raw_message.socket,
            "hello",
        )
        done.set()

    try:
        await broker.start()
        await broker.publish("hello", "a")
        await asyncio.wait_for(done.wait(), 1)
    finally:
        await broker.stop()


async def test_fake_peer_has_independent_socket_roles() -> None:
    sender = ZMQBroker(endpoint_aliases={"a": "inproc://roles"})
    receiver = ZMQBroker(endpoint_aliases={"a": "inproc://roles"})

    @receiver.subscriber("a")
    async def handle(message: str) -> None:
        assert message == "hello"

    async with TestZMQBroker(sender, receiver):
        await sender.publish("hello", "a")
        handle.mock.assert_called_once_with("hello")
