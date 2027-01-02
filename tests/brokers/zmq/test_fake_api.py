import asyncio

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import SetupError
from faststream.zmq import ZMQPattern
from tests.brokers.base.testclient import BrokerMockTestcase
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestPeerSelection(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_independent_pulls(self, with_real: bool) -> None:
        address = "inproc://independent-pulls"
        sender, reader, worker = (self.get_broker() for _ in range(3))
        publisher = sender.publisher(address, bind=True)
        manual = reader.subscriber(address, bind=False)
        seen: list[int] = []
        done = asyncio.Event()

        @worker.subscriber(address, bind=False)
        async def handle(body: int) -> None:
            seen.append(body)
            if len(seen) == 3:
                done.set()

        async with self.patch_broker(sender, reader, worker, with_real=with_real):
            for i in range(6):
                await publisher.publish(i)
            await asyncio.wait_for(done.wait(), 1)
            received = []
            for _ in range(3):
                message = await manual.get_one(timeout=0.5)
                assert message is not None
                value = await message.decode()
                assert isinstance(value, int)
                received.append(value)
            assert sorted([*seen, *received]) == list(range(6))

    async def test_fake_inproc_contexts(self) -> None:
        address = "inproc://contexts"
        with zmq.asyncio.Context() as first, zmq.asyncio.Context() as second:
            sender = self.get_broker(zmq_context=first)
            other = self.get_broker(zmq_context=second)
            peer = self.get_broker(zmq_context=first)
            received: list[str] = []

            @other.router(address, pattern=ZMQPattern.PUB_SUB).subscriber()
            async def isolated(body: str) -> None:
                received.append("other")

            @peer.router(address, pattern=ZMQPattern.PUB_SUB).subscriber()
            async def shared(body: str) -> None:
                received.append(body)

            async with self.patch_broker(sender, other, peer):
                await sender.publish("test", address, topic="news")
                assert received == ["test"]


class TestPublisherRecording(ZMQMemoryTestcaseConfig):
    async def test_publisher_without_declared_receiver_and_unsupported_rpc(self) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://fake-publisher"})
        publisher = broker.publisher("a")
        async with self.patch_broker(broker) as client:
            await publisher.publish("hello")
            publisher.mock.assert_called_once_with("hello")
            with pytest.raises(SetupError):
                await client.request("unsupported", "a")

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_publisher_records_every_send(self, with_real: bool) -> None:
        address = "inproc://round-robin"
        broker = self.get_broker()
        publisher = broker.publisher(address)

        @broker.subscriber(address)
        async def first(body: str) -> None:
            pass

        @broker.subscriber(address)
        async def second(body: str) -> None:
            pass

        async with self.patch_broker(broker, with_real=with_real):
            for i in range(4):
                await publisher.publish(f"item{i}")
            assert publisher.mock.call_count == 4

    async def test_publisher_records_only_exact_topic(self) -> None:
        address = "inproc://prefix"
        broker = self.get_broker()
        router = broker.router(address, pattern=ZMQPattern.PUB_SUB)
        publisher = router.publisher("a")

        @router.subscriber("a")
        async def handle(body: str) -> None:
            pass

        async with self.patch_broker(broker):
            await broker.publish("no", address, topic="ab")
            await broker.publish("yes", address, topic="a")
            publisher.mock.assert_called_once_with("yes")
            assert handle.mock.call_count == 2


class TestManualDelivery(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "topic",
        (pytest.param(None, id="no-topic"), pytest.param("orders.created", id="orders")),
    )
    async def test_manual_fake_messages(self, topic: str | None) -> None:
        address = "inproc://manual"
        broker = self.get_broker()
        if topic is None:
            receiver = broker.subscriber(address)
        else:
            receiver = broker.router(address, pattern=ZMQPattern.PUB_SUB).subscriber(
                "orders."
            )
        async with self.patch_broker(broker):
            if topic is not None:
                await broker.publish("unrelated", address, topic="other")
            assert await receiver.get_one(timeout=0) is None
            iterator = receiver.__aiter__()
            for body in ("first", "second"):
                await broker.publish(body, address, topic=topic)
                message = await asyncio.wait_for(anext(iterator), 1)
                assert message.raw_message.topic == (topic or address)
                assert message.raw_message.socket is None
                assert await message.decode() == body
            pending = asyncio.create_task(receiver.get_one(timeout=10))
            await asyncio.sleep(0)
        assert await asyncio.wait_for(pending, 1) is None
        async with self.patch_broker(broker):
            assert await receiver.get_one(timeout=0) is None

    async def test_manual_fake_rep(self) -> None:
        broker = self.get_broker()
        address = "inproc://manual-rep"
        receiver = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async with self.patch_broker(broker):
            request = asyncio.create_task(broker.request("hello", address, timeout=1))
            try:
                message = await receiver.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == "hello"
            finally:
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)

    async def test_manual_fake_exclusive(self) -> None:
        broker = self.get_broker()
        manual = broker.subscriber("inproc://shared")

        @broker.subscriber("inproc://shared")
        async def echo(body: str) -> None:
            pass

        async with self.patch_broker(broker):
            await broker.publish("hello", "inproc://shared")
            echo.mock.assert_called_once_with("hello")
            with pytest.raises(SetupError, match="exclusive"):
                await manual.get_one(timeout=0)

    async def test_full_queue_shutdown(self) -> None:
        broker = self.get_broker(socket_options={zmq.RCVHWM: 1})
        address = "inproc://full"
        receiver = broker.router(address, pattern=ZMQPattern.PUB_SUB).subscriber()
        async with self.patch_broker(broker):
            readers = [
                asyncio.create_task(receiver.get_one(timeout=10)) for _ in range(3)
            ]
            await asyncio.sleep(0)
            await broker.publish("one", address, topic="test")
        messages = await asyncio.wait_for(asyncio.gather(*readers), 1)
        assert [await msg.decode() for msg in messages if msg is not None] == ["one"]


class TestFanoutErrors(ZMQMemoryTestcaseConfig):
    async def test_fanout_handler_error(self) -> None:
        broker = self.get_broker()
        address = "inproc://fanout-error"
        router = broker.router(address, pattern=ZMQPattern.PUB_SUB)
        received: list[str] = []

        @router.subscriber("orders.")
        async def fail(body: str) -> None:
            raise ValueError(body)

        @router.subscriber("orders.created")
        async def consume(body: str) -> None:
            received.append(body)

        async with self.patch_broker(broker):
            with pytest.raises(ValueError, match="order"):
                await broker.publish("order", address, topic="orders.created")
            assert received == ["order"]


class TestMocks(ZMQMemoryTestcaseConfig, BrokerMockTestcase):
    pass
