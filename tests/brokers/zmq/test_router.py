import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from typing import Any, cast

import pytest
import zmq.asyncio

from faststream.exceptions import SetupError
from faststream.redis import RedisRouter
from faststream.zmq import (
    PubSubRouter,
    PushPullRouter,
    TestZMQBroker,
    ZMQBroker,
    ZMQRoute,
)
from faststream.zmq.annotations import Client, Context, Socket, ZMQMessage
from faststream.zmq.message import (
    ZMQMessage as ParsedMessage,
    ZMQRawMessage,
)

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@asynccontextmanager
async def pipeline(
    mode: str, prefix: str, endpoint_for: Callable[[str], str]
) -> AsyncGenerator[None, None]:
    context = zmq.asyncio.Context()
    routes = {prefix + t: endpoint_for(mode) for t in ("test-topic", "another-topic")}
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


class TestRouterPipeline:
    @pytest.mark.parametrize(
        "prefix",
        (pytest.param("", id="no-prefix"), pytest.param("prefix_", id="prefixed")),
    )
    async def test_fake_pipeline(
        self, prefix: str, endpoint_for: Callable[[str], str]
    ) -> None:
        async with pipeline("fake", prefix, endpoint_for):
            pass

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "transport", (pytest.param("tcp", id="tcp"), pytest.param("inproc", id="inproc"))
    )
    @pytest.mark.parametrize(
        "prefix",
        (pytest.param("", id="no-prefix"), pytest.param("prefix_", id="prefixed")),
    )
    async def test_real_pipeline(
        self, transport: str, prefix: str, endpoint_for: Callable[[str], str]
    ) -> None:
        async with pipeline(transport, prefix, endpoint_for):
            pass

    async def test_delayed_routes_and_multiple_brokers(self) -> None:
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


class TestRouterContext:
    @pytest.mark.connected()
    async def test_native_annotations(self) -> None:
        broker = ZMQBroker(endpoint_aliases={"a": "inproc://annotation"})
        done = asyncio.Event()

        @broker.subscriber("a")
        async def handle(
            body: str,
            client: Client,
            context: Context,
            socket: Socket,
            message: ZMQMessage,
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

    async def test_fake_peer_has_independent_socket_roles(self) -> None:
        sender = ZMQBroker(endpoint_aliases={"a": "inproc://roles"})
        receiver = ZMQBroker(endpoint_aliases={"a": "inproc://roles"})

        @receiver.subscriber("a")
        async def handle(message: str) -> None:
            assert message == "hello"

        async with TestZMQBroker(sender, receiver):
            await sender.publish("hello", "a")
            handle.mock.assert_called_once_with("hello")


class TestFilterIdentity:
    @pytest.mark.parametrize(
        "custom",
        (
            pytest.param(False, id="default-parser"),
            pytest.param(True, id="custom-parser"),
        ),
    )
    async def test_filter_identity(self, custom: bool) -> None:
        address = "inproc://identity"
        ids: list[str] = []

        async def parse(raw: ZMQRawMessage) -> ParsedMessage:
            return ParsedMessage(raw_message=raw, body=raw.frames.pop())

        broker = ZMQBroker()
        subscriber = broker.subscriber(address, parser=parse if custom else None)

        def reject(message: ParsedMessage) -> bool:
            ids.append(message.message_id)
            return False

        @subscriber(filter=reject)
        async def rejected(body: str) -> None:
            pytest.fail(body)

        @subscriber
        async def fallback(body: str, message: ZMQMessage) -> None:
            ids.append(message.message_id)

        async with TestZMQBroker(broker, connect_only=False):
            await broker.publish("first", address)
            await broker.publish("second", address)
        assert len(ids) == 4
        assert ids[0] == ids[1] != ids[2] == ids[3]


class TestRouterRegistration:
    @pytest.mark.connected()
    async def test_move_after_schema(self) -> None:
        address = "inproc://moved"
        router = PubSubRouter(address)
        router.subscriber("test")
        broker = ZMQBroker(routers=[router])
        assert broker.specification.url == [address]
        other = ZMQBroker()
        other.include_router(router)
        broker.subscriber(address)
        async with broker:
            await broker.start()
            assert broker.specification.url == [address]
            assert other.specification.url == [address]

    @pytest.mark.connected()
    async def test_move_router_after_stop(self) -> None:
        address = "inproc://move-after-stop"
        router = PushPullRouter(address)
        receiver = router.subscriber()
        first = ZMQBroker(routers=(router,))
        second = ZMQBroker()
        async with first:
            await first.start()
            with pytest.raises(SetupError, match="active"):
                second.include_router(router)
            assert router.parent is first
            assert not second.routers
        second.include_router(router)
        async with second:
            await second.start()
            await second.publish("next", address)
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "next"

    @pytest.mark.connected()
    async def test_failed_registration_preserves_routes(self) -> None:
        address = "inproc://rollback"
        router = PubSubRouter(address, routers=[PubSubRouter("missing")])
        parent = ZMQBroker(routers=[router])
        broker = ZMQBroker()
        async with broker:
            connection = await broker.connect()
            with pytest.raises(SetupError, match="missing"):
                broker.include_router(router)
            assert router.parent is parent
            assert not broker.routers
            assert not broker.config.routes
            assert not connection.routes
            broker.include_router(PushPullRouter(address))
        async with broker:
            await broker.start()
            assert broker.running

    async def test_incompatible_router(self) -> None:
        broker = ZMQBroker()
        parent = RedisRouter()
        child = RedisRouter()
        parent.include_router(child)
        with pytest.raises(SetupError, match="RedisRouter"):
            broker.include_router(cast("Any", child))
        assert child.parent is parent
        assert not broker.routers
