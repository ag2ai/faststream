import asyncio

import pytest

from faststream.exceptions import (
    FeatureNotSupportedException,
    SetupError,
    StopConsume,
)
from faststream.response.publish_type import PublishType
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.annotations import Socket
from faststream.zmq.config import ZMQPattern
from faststream.zmq.response import ZMQPublishCommand
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


async def test_configuration_failures() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://a"})
    async with TestZMQBroker(broker) as client:
        with pytest.raises(SetupError):
            await client.publish("hello", "unknown")
        with pytest.raises(FeatureNotSupportedException):
            await client.config.producer.publish_batch(
                ZMQPublishCommand(None, topic="a", _publish_type=PublishType.PUBLISH)
            )


@pytest.mark.connected()
async def test_with_real_publisher() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://with-real"})
    publisher = broker.publisher("a")
    async with TestZMQBroker(broker, with_real=True):
        recorded = asyncio.Event()
        publisher.mock.side_effect = lambda _: recorded.set()
        await publisher.publish("hello")
        await asyncio.wait_for(recorded.wait(), 1)
        publisher.mock.assert_called_once_with("hello")


@pytest.mark.connected()
@pytest.mark.parametrize("pattern", (ZMQPattern.PUSH_PULL, ZMQPattern.PUB_SUB))
async def test_one_receive_loop_per_socket(pattern: ZMQPattern) -> None:

    broker = ZMQBroker(endpoint_aliases={"a": "inproc://shared-receiver"})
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
async def test_stop_consume_does_not_await_own_receive_task() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://stop-consume"})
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


@pytest.mark.parametrize("timeout", (-1, float("inf"), float("nan")))
async def test_invalid_request_timeout(timeout: float) -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://a"})
    with pytest.raises(ValueError, match="finite"):
        await broker.request("hello", "a", timeout=timeout)
    async with TestZMQBroker(broker) as client:
        with pytest.raises(ValueError, match="finite"):
            await client.request("hello", "a", timeout=timeout)


@pytest.mark.connected()
async def test_rpc_recovers_after_native_socket_is_closed() -> None:

    broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://recover-rep"})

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


async def test_req_rep_requires_one_worker() -> None:
    broker = ZMQBroker()
    router = broker.router("inproc://requests", pattern=ZMQPattern.REQ_REP)
    with pytest.raises(SetupError, match="max_workers=1"):
        router.subscriber(max_workers=2)


async def test_publisher_does_not_treat_topic_as_endpoint() -> None:
    broker = ZMQBroker(endpoint_aliases={"orders": "inproc://orders"})
    publisher = broker.router("inproc://jobs").publisher()
    async with TestZMQBroker(broker):
        with pytest.raises(SetupError, match="Only PUB/SUB"):
            await publisher.publish("hello", topic="orders")


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_req_rep_publisher_rejects_one_way_send(with_real: bool) -> None:
    broker = ZMQBroker()
    router = broker.router("inproc://requests", pattern=ZMQPattern.REQ_REP)
    publisher = router.publisher()
    async with TestZMQBroker(broker, with_real=with_real):
        with pytest.raises(FeatureNotSupportedException, match="request"):
            await publisher.publish("hello")
