import asyncio
import threading
from typing import Any
from unittest.mock import patch

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq import TestZMQBroker, ZMQBroker, ZMQPattern
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


class TestTransport:
    @pytest.mark.parametrize(
        "body",
        (
            pytest.param("hello", id="text"),
            pytest.param(b"\xff\x00", id="binary"),
            pytest.param({"name": "John", "user_id": 1}, id="object"),
        ),
    )
    async def test_publish_subscribe(self, endpoint: str, body: Any) -> None:
        context = zmq.asyncio.Context()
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

    async def test_native_peer(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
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


class TestConnectionLifecycle:
    async def test_partial_start_and_restart(self) -> None:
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

    async def test_real_test_broker_uses_native_peer(self) -> None:
        address = "inproc://native-peer"
        context = zmq.asyncio.Context()
        broker = ZMQBroker(zmq_context=context)
        publisher = broker.publisher(address)
        try:
            with context.socket(zmq.PULL) as peer:
                peer.bind(address)
                async with TestZMQBroker(broker, with_real=True):
                    await publisher.publish("hello")
                    assert await asyncio.wait_for(peer.recv(), 1) == b"hello"
                    publisher.mock.assert_called_once_with("hello")
        finally:
            context.term()


class TestSocketShutdown:
    async def test_short_lived_tcp_client_flushes_large_message(self) -> None:
        payload = b"x" * (8 * 1024 * 1024)
        with zmq.asyncio.Context() as context, context.socket(zmq.PULL) as receiver:
            receiver.bind("tcp://127.0.0.1:*")
            endpoint = receiver.getsockopt_string(zmq.LAST_ENDPOINT)
            async with ZMQBroker() as client:
                await client.publish(payload, endpoint)
            assert await asyncio.wait_for(receiver.recv(), 2) == payload

    async def test_owned_context_termination(self) -> None:
        broker = ZMQBroker(socket_options={zmq.LINGER: 300})
        owner = threading.get_ident()
        threads: list[int] = []
        terminate = zmq.asyncio.Context.term

        def record_termination(context: zmq.asyncio.Context) -> None:
            threads.append(threading.get_ident())
            terminate(context)

        with patch.object(zmq.asyncio.Context, "term", record_termination):
            async with broker:
                connection = await broker.connect()
                assert not connection.context.closed
        assert connection.context.closed
        assert len(threads) == 1
        assert threads[0] != owner


class TestIdleReceiver:
    async def test_idle_receiver_waits_for_data(self) -> None:
        broker = ZMQBroker(socket_options={zmq.RCVTIMEO: 0})
        address = "inproc://nonblocking"
        done = asyncio.Event()

        @broker.subscriber(address)
        async def consume(body: str) -> None:
            done.set()

        async with broker:
            await broker.start()
            connection = await broker.connect()
            socket = connection.socket(address, "subscriber")
            with patch.object(
                socket, "recv_multipart", wraps=socket.recv_multipart
            ) as recv:
                await asyncio.sleep(0.05)
                assert recv.call_count <= 10
                await broker.publish("hello", address)
                await asyncio.wait_for(done.wait(), 1)

    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="pull"),
            pytest.param(ZMQPattern.REQ_REP, id="rep"),
        ),
    )
    async def test_idle_manual_iterator(self, pattern: ZMQPattern) -> None:
        address = "inproc://nonblocking-iterator"
        broker = ZMQBroker(socket_options={zmq.RCVTIMEO: 0})
        receiver = broker.router(address, pattern=pattern).subscriber()
        async with broker:
            await broker.start()
            connection = await broker.connect()
            socket = connection.socket(address, "subscriber")
            with patch.object(
                socket, "recv_multipart", wraps=socket.recv_multipart
            ) as recv:
                pending = asyncio.ensure_future(anext(receiver.__aiter__()))
                await asyncio.sleep(0.05)
                await receiver.stop()
                with pytest.raises(StopAsyncIteration):
                    await asyncio.wait_for(pending, 1)
                assert 0 < recv.call_count <= 10

    async def test_ready_manual_pull(self) -> None:
        address = "inproc://ready-pull"
        broker = ZMQBroker()
        receiver = broker.subscriber(address)
        async with broker:
            await broker.start()
            connection = await broker.connect()
            await broker.publish("queued", address)
            assert await connection.socket(address, "subscriber").poll(1000)
            message = await receiver.get_one(timeout=0)
            assert message is not None
            assert await message.decode() == "queued"
            assert await receiver.get_one(timeout=0) is None


class TestPublisherRestart:
    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub"),
        ),
    )
    async def test_bound_inproc_publisher_reset(self, pattern: ZMQPattern) -> None:
        address = "inproc://bound-publisher"
        broker = ZMQBroker(endpoint_aliases={"jobs": address}, send_timeout=0.1)
        router = broker.router(
            "jobs", pattern=pattern, publisher_bind=True, subscriber_bind=False
        )
        received = asyncio.Event()

        @router.subscriber()
        async def handle(body: str) -> None:
            if body == "next":
                received.set()

        async with broker:
            await broker.start()
            connection = await broker.connect()
            publisher = connection.socket(address, "publisher")
            with pytest.raises(IncorrectState, match="bound inproc"):
                connection.reset_publisher("jobs")
            assert connection.socket("jobs", "publisher") is publisher
            topic = "" if pattern == ZMQPattern.PUB_SUB else None
            await publish_until(
                lambda: broker.publish("next", address, topic=topic), received
            )

    async def test_separate_inproc_receiver_restart(self) -> None:
        context = zmq.asyncio.Context()
        address = "inproc://restart"
        receiver = ZMQBroker(zmq_context=context)
        sender = ZMQBroker(
            zmq_context=context, endpoint_aliases={"jobs": address}, send_timeout=0.1
        )
        sub = receiver.subscriber(address)
        try:
            async with sender:
                connection = await sender.connect()
                for body in ("first", "second"):
                    async with receiver:
                        await receiver.start()
                        if body == "second":
                            connection.reset_publisher("jobs")
                        await sender.publish(body, address)
                        message = await sub.get_one(timeout=1)
                        assert message is not None
                        assert await message.decode() == body
        finally:
            context.term()
