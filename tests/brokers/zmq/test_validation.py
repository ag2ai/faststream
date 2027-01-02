import asyncio

import pytest
import zmq.asyncio

from faststream.exceptions import (
    FeatureNotSupportedException,
    SetupError,
    StopConsume,
)
from faststream.response.publish_type import PublishType
from faststream.zmq.annotations import Socket
from faststream.zmq.config import ZMQPattern
from faststream.zmq.response import ZMQPublishCommand
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestConfiguration(ZMQMemoryTestcaseConfig):
    async def test_configuration_failures(self) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://a"})
        async with self.patch_broker(broker) as client:
            with pytest.raises(SetupError):
                await client.publish("hello", "unknown")
            with pytest.raises(FeatureNotSupportedException):
                await client.config.producer.publish_batch(
                    ZMQPublishCommand(None, topic="a", _publish_type=PublishType.PUBLISH)
                )


class TestConnectedConfiguration(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "bind", (pytest.param(True, id="bind"), pytest.param(False, id="connect"))
    )
    async def test_with_real_publisher(self, bind: bool) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://with-real"})
        publisher = broker.publisher("a", bind=bind)
        async with self.patch_broker(broker, with_real=True, with_fake_subscribers=True):
            recorded = asyncio.Event()
            publisher.mock.side_effect = lambda _: recorded.set()
            await publisher.publish("hello")
            await asyncio.wait_for(recorded.wait(), 1)
            publisher.mock.assert_called_once_with("hello")


class TestReceiveLoop(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub-sub"),
        ),
    )
    async def test_one_receive_loop_per_socket(self, pattern: ZMQPattern) -> None:

        broker = self.get_broker(endpoint_aliases={"a": "inproc://shared-receiver"})
        router = broker.router("a", pattern=pattern)
        seen: list[str] = []
        done = asyncio.Event()

        @router.subscriber()
        async def first(message: str) -> None:
            seen.append("first")
            if len(seen) >= 2:
                done.set()

        @router.subscriber()
        async def second(message: str) -> None:
            seen.append("second")
            if len(seen) >= 2:
                done.set()

        try:
            await broker.start()
            if pattern == ZMQPattern.PUSH_PULL:
                await broker.publish("hello", "a")
                await broker.publish("hello", "a")
                await asyncio.wait_for(done.wait(), 1)
                assert seen in (["first", "second"], ["second", "first"])
            else:
                await publish_until(lambda: broker.publish("hello", "a", topic=""), done)
                assert set(seen) == {"first", "second"}
            connection = await broker.connect()
            assert len(connection._receive_tasks) == 1
        finally:
            await broker.stop()

    @pytest.mark.connected()
    async def test_stop_consume_does_not_await_own_receive_task(self) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://stop-consume"})
        done = asyncio.Event()
        sub = broker.subscriber("a")

        @sub
        async def handle(body: str) -> None:
            done.set()
            raise StopConsume

        try:
            await broker.start()
            await broker.publish("stop", "a")
            await asyncio.wait_for(done.wait(), 1)
            await asyncio.wait_for(broker.stop(), 1)
            assert not sub.running
        finally:
            await broker.stop()


class TestRequestTimeout(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "timeout",
        (
            pytest.param(-1, id="negative"),
            pytest.param(float("inf"), id="infinite"),
            pytest.param(float("nan"), id="nan"),
        ),
    )
    async def test_invalid_request_timeout(self, timeout: float) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://a"})
        with pytest.raises(ValueError, match="finite"):
            await broker.request("hello", "a", timeout=timeout)
        async with self.patch_broker(broker) as client:
            with pytest.raises(ValueError, match="finite"):
                await client.request("hello", "a", timeout=timeout)
            await client.publish("valid", "a")

    async def test_invalid_request_timeout_with_override(self) -> None:
        broker = self.get_broker()
        publisher = broker.router("inproc://rpc", pattern=ZMQPattern.REQ_REP).publisher()
        async with self.patch_broker(broker):
            with pytest.raises(ValueError, match="finite"):
                await publisher.request("hello", "inproc://other", timeout=-1)
            await broker.publish("valid", "inproc://other")


class TestConnectedReplySocket(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_rpc_recovers_after_native_socket_is_closed(self) -> None:

        broker = self.get_broker(endpoint_aliases={"rpc": "inproc://recover-rep"})

        @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(value: str, socket: Socket) -> str:
            if value == "close":
                socket.close(linger=0)
            return value

        try:
            await broker.start()
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("close", "rpc", timeout=0.05)
            response = await broker.request("next", "rpc", timeout=2)
            assert await response.decode() == "next"
        finally:
            await broker.stop()


class TestReplySocket(ZMQMemoryTestcaseConfig):
    async def test_req_rep_requires_one_worker(self) -> None:
        broker = self.get_broker()
        router = broker.router("inproc://requests", pattern=ZMQPattern.REQ_REP)
        with pytest.raises(SetupError, match="max_workers=1"):
            router.subscriber(max_workers=2)


class TestPublisherValidation(ZMQMemoryTestcaseConfig):
    async def test_publisher_does_not_treat_topic_as_endpoint(self) -> None:
        broker = self.get_broker(endpoint_aliases={"orders": "inproc://orders"})
        publisher = broker.router("inproc://jobs").publisher()
        async with self.patch_broker(broker):
            with pytest.raises(SetupError, match="Only PUB/SUB"):
                await publisher.publish("hello", topic="orders")

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_req_rep_publisher_rejects_one_way_send(self, with_real: bool) -> None:
        broker = self.get_broker()
        router = broker.router("inproc://requests", pattern=ZMQPattern.REQ_REP)
        publisher = router.publisher()
        async with self.patch_broker(broker, with_real=with_real):
            with pytest.raises(FeatureNotSupportedException, match="request"):
                await publisher.publish("hello")


class TestEndpointAlias(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "alias",
        (
            pytest.param("", id="empty"),
            pytest.param("inproc://jobs", id="inproc"),
            pytest.param("tcp://127.0.0.1:5555", id="tcp"),
            pytest.param("ipc:///tmp/jobs", id="ipc"),
        ),
    )
    async def test_invalid_endpoint_alias(self, alias: str) -> None:
        with pytest.raises(SetupError, match="alias"):
            self.get_broker(endpoint_aliases={alias: "inproc://rpc"})


class TestTemporaryReceivers(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "bind", (pytest.param(True, id="bind"), pytest.param(False, id="connect"))
    )
    async def test_temporary_pulls(self, bind: bool) -> None:
        brokers = (self.get_broker(), self.get_broker())
        addresses = ("inproc://first", "inproc://second")
        for broker, address in zip(brokers, addresses, strict=True):
            broker.publisher(address, bind=bind)
        async with self.patch_broker(
            *brokers, with_real=True, with_fake_subscribers=True
        ):
            for broker, address in zip(brokers, addresses, strict=True):
                await broker.publish("test", address)
        for broker, address in zip(brokers, addresses, strict=True):
            assert not broker.subscribers
            assert broker.config.route(address).subscriber_bind
            broker.subscriber(address, bind=False)
            async with broker:
                connection = await broker.connect()
                assert not connection.route(address).subscriber_bind

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "shared", (pytest.param(False, id="isolated"), pytest.param(True, id="shared"))
    )
    async def test_temporary_pull_per_context(self, shared: bool) -> None:
        address = "inproc://same-name"
        context = self.context
        brokers = [
            self.get_broker(zmq_context=context if shared else None, send_timeout=0.1)
            for _ in range(2)
        ]
        for broker in brokers:
            broker.publisher(address, bind=False)
        async with self.patch_broker(
            *brokers, with_real=True, with_fake_subscribers=True
        ):
            assert sum(len(b.subscribers) for b in brokers) == (1 if shared else 2)
            for broker in brokers:
                await broker.publish("test", address)
        assert all(not b.subscribers for b in brokers)

    @pytest.mark.connected()
    async def test_transient_publisher_restart(self) -> None:
        address = "inproc://ephemeral"
        broker = self.get_broker(endpoint_aliases={"jobs": address})
        temporary = broker.publisher("jobs", bind=True, persistent=False)
        async with broker:
            await broker.start()
            connection = await broker.connect()
            assert connection.route(address).publisher_bind
        del temporary
        assert not broker.publishers
        broker.publisher(address, bind=False)
        async with broker:
            await broker.start()
            connection = await broker.connect()
            assert not connection.route("jobs").publisher_bind


@pytest.mark.parametrize(
    "with_real",
    (
        pytest.param(False, id="memory"),
        pytest.param(True, id="real", marks=pytest.mark.connected),
    ),
)
class TestSocketConfiguration(ZMQMemoryTestcaseConfig):
    async def test_multipart_conflation(self, queue: str, with_real: bool) -> None:
        broker = self.get_broker(socket_options={zmq.CONFLATE: 1})
        router = broker.router(queue, pattern=ZMQPattern.PUB_SUB)
        publisher = router.publisher("orders")

        with pytest.raises(SetupError, match="CONFLATE"):
            async with self.patch_broker(broker, with_real=with_real):
                await publisher.publish("created")

    async def test_both_sides_bind(self, queue: str, with_real: bool) -> None:
        address = queue
        broker = self.get_broker(endpoint_aliases={"jobs": address})

        @broker.subscriber("jobs")
        async def handle(body: str) -> None: ...

        publisher = broker.publisher(address, bind=True)
        with pytest.raises(SetupError, match="bind"):
            async with self.patch_broker(broker, with_real=with_real):
                await publisher.publish("job")
