import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from uuid import uuid4

import pytest
import zmq

from faststream.exceptions import SetupError
from faststream.zmq.annotations import ZMQMessage
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


async def publish_until(send: Callable[[], Awaitable[None]], done: asyncio.Event) -> None:
    async def probe() -> None:
        while not done.is_set():
            await send()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(done.wait(), 0.01)

    await asyncio.wait_for(probe(), 3)


class TestMultipartOptions(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "publish", (pytest.param(True, id="publish"), pytest.param(False, id="subscribe"))
    )
    async def test_multipart_conflation(self, publish: bool) -> None:
        address = "inproc://conflated"
        router = self.get_router(
            address, publisher_bind=publish, subscriber_bind=not publish
        )
        broker = self.get_broker(routers=[router], socket_options={zmq.CONFLATE: 1})
        async with broker:
            if publish:
                with pytest.raises(SetupError, match="CONFLATE"):
                    await broker.publish("created", address, topic="orders")
            else:
                with pytest.raises(SetupError, match="CONFLATE"):
                    await router.subscriber().start()


class TestSubscriptionFanout(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "subscriber_bind",
        (
            pytest.param(True, id="subscriber-bind"),
            pytest.param(False, id="subscriber-connect"),
        ),
    )
    async def test_shared_socket_prefix_fanout(
        self, endpoint: str, subscriber_bind: bool
    ) -> None:
        broker = self.get_broker(endpoint_aliases={"bus": endpoint})
        router = self.get_router(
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
                    s
                    for (_, role), s in connection._sockets.items()
                    if role == "subscriber"
                })
                == 1
            )
        finally:
            await broker.stop()


class TestNativePubSub(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_native_pub_sub(self, endpoint: str) -> None:
        context = self.context
        broker = self.get_broker(endpoint_aliases={"bus": endpoint})
        router = self.get_router("bus")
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

    @pytest.mark.connected()
    async def test_publish_to_native_sub(self, endpoint: str) -> None:
        context = self.context
        broker = self.get_broker(
            endpoint_aliases={"a": endpoint},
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
                await publish_until(
                    lambda: broker.publish(b"hello", "a", topic="a"), done
                )
                await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            peer.close(0)
            await broker.stop()


class TestTopicDelivery(ZMQMemoryTestcaseConfig):
    async def test_fake_prefix_fanout(self) -> None:
        endpoint = f"inproc://{uuid4()}"
        router = self.get_router(endpoint)
        broker = self.get_broker(routers=[router])
        seen: list[str] = []

        @router.subscriber("a")
        async def first(message: str) -> None:
            seen.append(message)

        @router.subscriber("ab")
        async def second(message: str) -> None:
            seen.append(message)

        async with self.patch_broker(broker) as client:
            await client.publish("hello", endpoint, topic="ab")
            first.mock.assert_called_once_with("hello")
            second.mock.assert_called_once_with("hello")
        assert seen == ["hello", "hello"]

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="fake"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    @pytest.mark.parametrize(
        "prefix",
        (pytest.param("", id="no-prefix"), pytest.param("orders.", id="prefixed")),
    )
    async def test_published_topic(self, with_real: bool, prefix: str) -> None:
        address = "inproc://orders"
        router = self.get_router(address)
        broker = self.get_broker(routers=[router])
        received: asyncio.Future[tuple[str, str | None, bytes]] = (
            asyncio.get_running_loop().create_future()
        )

        @router.subscriber(prefix)
        async def handle(body: str, message: ZMQMessage) -> None:
            raw = message.raw_message
            received.set_result((raw.topic, raw.subscription, raw.frames[0]))

        async with self.patch_broker(broker, with_real=with_real):
            await broker.publish("created", address, topic="orders.created")
            assert await asyncio.wait_for(received, 1) == (
                "orders.created",
                prefix,
                b"orders.created",
            )


class TestConnectedTopicDelivery(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_dynamic_topics_share_one_publisher(self) -> None:
        broker = self.get_broker()
        endpoint = f"inproc://{uuid4()}"
        async with broker:
            for index in range(100):
                await broker.publish("update", endpoint, topic=f"orders.{index}")
            connection = await broker.connect()
            assert list(connection._sockets) == [(endpoint, "publisher")]
            assert list(connection.routes) == [endpoint]

    @pytest.mark.connected()
    async def test_slow_subscriber_can_use_framework_workers(self) -> None:
        broker = self.get_broker()
        router = self.get_router(f"inproc://{uuid4()}")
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

    @pytest.mark.connected()
    async def test_manual_sub_burst(self) -> None:
        address = "inproc://burst"
        router = self.get_router(address)
        broker = self.get_broker(routers=[router], socket_options={zmq.RCVHWM: 8})
        receiver = router.subscriber("jobs")
        async with broker:
            await broker.start()
            connection = await broker.connect()
            publisher = connection.socket(address, "publisher")
            for index in range(64):
                await publisher.send_multipart([b"jobs", str(index).encode()])
            for index in range(64):
                message = await receiver.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == index
