import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from uuid import uuid4

import pytest
import zmq
import zmq.asyncio

from faststream.zmq import PubSubRouter, TestZMQBroker, ZMQBroker
from tests.brokers.zmq.test_transport import endpoint_for

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


async def publish_until(send: Callable[[], Awaitable[None]], done: asyncio.Event) -> None:
    async def probe() -> None:
        while not done.is_set():
            await send()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(done.wait(), 0.01)

    await asyncio.wait_for(probe(), 3)


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
@pytest.mark.parametrize("subscriber_bind", (True, False))
async def test_shared_socket_prefix_fanout(transport: str, subscriber_bind: bool) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(endpoint_aliases={"bus": endpoint}, zmq_context=context)
    router = PubSubRouter(
        "bus", subscriber_bind=subscriber_bind, publisher_bind=not subscriber_bind
    )
    broker.include_router(router)
    publisher = router.publisher("ab")
    seen: set[str] = set()
    done = asyncio.Event()

    def handler_for(topic: str) -> Callable[[str], Awaitable[None]]:
        async def handle(message: str) -> None:
            assert message == "hello"
            seen.add(topic)
            if seen == {"a", "ab", ""}:
                done.set()

        return handle

    for topic in ("a", "ab", ""):
        router.subscriber(topic)(handler_for(topic))
    try:
        await broker.start()
        await publish_until(lambda: publisher.publish("hello"), done)
        connection = await broker.connect()
        assert len(connection._receive_tasks) == 1
        assert (
            len({
                s for (_, role), s in connection._sockets.items() if role == "subscriber"
            })
            == 1
        )
    finally:
        await broker.stop()
        context.term()


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_native_pub_sub(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(endpoint_aliases={"bus": endpoint}, zmq_context=context)
    router = PubSubRouter("bus")
    broker.include_router(router)
    native = context.socket(zmq.PUB)
    native.bind(endpoint)
    done = asyncio.Event()

    @router.subscriber("a")
    async def handle(body: bytes) -> None:
        assert body == b"\xff"
        done.set()

    async def send() -> None:
        await native.send_multipart([b"a\xff", b"\xff"])

    try:
        await broker.start()
        await publish_until(send, done)
    finally:
        await broker.stop()
        native.close(0)
        context.term()


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_publish_to_native_sub(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(
        endpoint_aliases={"a": endpoint},
        zmq_context=context,
    )
    peer = context.socket(zmq.SUB)
    peer.setsockopt(zmq.SUBSCRIBE, b"a")
    peer.connect(endpoint)
    done = asyncio.Event()

    async def receive() -> None:
        assert await peer.recv_multipart() == [b"a", b"hello"]
        done.set()

    task = asyncio.create_task(receive())
    try:
        async with broker:
            await publish_until(lambda: broker.publish(b"hello", "a", topic="a"), done)
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        peer.close(0)
        await broker.stop()
        context.term()


async def test_fake_prefix_fanout() -> None:
    endpoint = f"inproc://{uuid4()}"
    router = PubSubRouter(endpoint)
    broker = ZMQBroker(routers=[router])
    seen: list[str] = []

    @router.subscriber("a")
    async def first(message: str) -> None:
        seen.append(message)

    @router.subscriber("ab")
    async def second(message: str) -> None:
        seen.append(message)

    async with TestZMQBroker(broker) as client:
        await client.publish("hello", endpoint, topic="ab")
        first.mock.assert_called_once_with("hello")
        second.mock.assert_called_once_with("hello")
    assert seen == ["hello", "hello"]


@pytest.mark.connected()
async def test_dynamic_topics_share_one_publisher() -> None:
    broker = ZMQBroker()
    endpoint = f"inproc://{uuid4()}"
    async with broker:
        for index in range(100):
            await broker.publish("update", endpoint, topic=f"orders.{index}")
        connection = await broker.connect()
        assert list(connection._sockets) == [(endpoint, "publisher")]
        assert list(connection.routes) == [endpoint]


@pytest.mark.connected()
async def test_slow_subscriber_can_use_framework_workers() -> None:
    broker = ZMQBroker()
    router = PubSubRouter(f"inproc://{uuid4()}")
    broker.include_router(router)
    first = asyncio.Event()
    release = asyncio.Event()
    second = asyncio.Event()
    publisher = router.publisher("orders.created")

    @router.subscriber("orders.", max_workers=2)
    async def slow(message: str) -> None:
        first.set()
        await release.wait()

    @router.subscriber("orders.created")
    async def other(message: str) -> None:
        second.set()

    async with broker:
        await broker.start()
        try:
            await publish_until(lambda: publisher.publish("hello"), first)
            await asyncio.wait_for(second.wait(), 1)
        finally:
            release.set()
