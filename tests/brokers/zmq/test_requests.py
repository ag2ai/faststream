import asyncio
from typing import Any

import pytest
import zmq
import zmq.asyncio

from faststream._internal.parser import DefaultCodec
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.config import ZMQPattern
from tests.brokers.zmq.test_transport import endpoint_for

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_rpc_and_concurrent_clients(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(
        endpoint_aliases={"rpc": endpoint},
        zmq_context=context,
        max_requests=2,
    )

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(name: str, user_id: int) -> str:
        return f"Hi, {name} {user_id}!"

    try:
        await broker.start()
        messages = await asyncio.gather(
            *(
                broker.request({"name": "John", "user_id": i}, "rpc", timeout=2)
                for i in range(5)
            )
        )
        expected: list[Any] = [f"Hi, John {i}!" for i in range(5)]
        assert [await m.decode() for m in messages] == expected
        publisher = broker.router("rpc", pattern=ZMQPattern.REQ_REP).publisher()
        result = await publisher.request({"name": "John", "user_id": 1})
        assert await result.decode() == expected[1]
        connection = await broker.connect()
        assert not connection._transient
    finally:
        await broker.stop()
        context.term()


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_error_then_success(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(endpoint_aliases={"rpc": endpoint}, zmq_context=context)

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(value: int) -> Any:
        if value == 0:
            msg = "failure"
            raise ValueError(msg)
        if value == 1:
            return object()
        return value

    try:
        await broker.start()
        for value in (0, 1, "invalid"):
            with pytest.raises(asyncio.TimeoutError):
                await broker.request(value, "rpc", timeout=0.05)
            response = await broker.request(2, "rpc", timeout=2)
            assert await response.decode() == 2
    finally:
        await broker.stop()
        context.term()


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_timeout_cancellation_and_late_reply(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(endpoint_aliases={"rpc": endpoint}, zmq_context=context)
    entered = asyncio.Event()
    release = asyncio.Event()

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(value: str) -> str:
        if value == "slow":
            entered.set()
            await release.wait()
        return value

    try:
        await broker.start()
        with pytest.raises(asyncio.TimeoutError):
            await broker.request("slow", "rpc", timeout=0.02)
        release.set()
        assert await (await broker.request("fast", "rpc", timeout=2)).decode() == "fast"
        entered.clear()
        release.clear()
        task = asyncio.create_task(broker.request("slow", "rpc", timeout=2))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        assert await (await broker.request("again", "rpc", timeout=2)).decode() == "again"
    finally:
        release.set()
        await broker.stop()
        context.term()


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_native_req_rep(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(
        endpoint_aliases={"rpc": endpoint},
        zmq_context=context,
    )
    peer = context.socket(zmq.REQ)

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(value: bytes) -> bytes:
        return value + b"!"

    try:
        await broker.start()
        peer.connect(endpoint)
        await peer.send_multipart([b"\xff"])
        assert await asyncio.wait_for(peer.recv_multipart(), 2) == [b"\xff!"]
    finally:
        await broker.stop()
        peer.close(0)
        context.term()


async def test_fake_rpc_failure_then_success() -> None:
    broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://rpc"})

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(value: str) -> str:
        if value == "error":
            msg = "failure"
            raise ValueError(msg)
        return "Hi!"

    async with TestZMQBroker(broker) as client:
        with pytest.raises(asyncio.TimeoutError):
            await client.request("error", "rpc", timeout=0.02)
        response = await client.request("hello", "rpc")
        assert (await response.decode(), response.headers, response.correlation_id) == (
            "Hi!",
            {},
            "",
        )


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
async def test_native_rep_peer(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    broker = ZMQBroker(
        endpoint_aliases={"rpc": endpoint},
        zmq_context=context,
    )
    peer = context.socket(zmq.REP)
    peer.bind(endpoint)

    async def reply() -> None:
        assert await peer.recv_multipart() == [b"hello"]
        await peer.send_multipart([b"world"])

    task = asyncio.create_task(reply())
    try:
        async with broker:
            response = await broker.request(b"hello", "rpc", timeout=2)
            assert await response.decode() == "world"
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await broker.stop()
        peer.close(0)
        context.term()


@pytest.mark.connected()
async def test_no_server_and_no_reply() -> None:
    broker = ZMQBroker(endpoint_aliases={"rpc": "tcp://127.0.0.1:1"})
    async with broker:
        with pytest.raises(asyncio.TimeoutError):
            await broker.request("hello", "rpc", timeout=0.02)
    broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://noreply"})
    handled: list[str] = []

    @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber(no_reply=True)
    async def handle(value: str) -> str:
        handled.append(value)
        return value

    try:
        await broker.start()
        with pytest.raises(asyncio.TimeoutError):
            await broker.request("hello", "rpc", timeout=0.05)
        with pytest.raises(asyncio.TimeoutError):
            await broker.request("again", "rpc", timeout=0.05)
        assert handled == ["hello", "again"]
    finally:
        await broker.stop()


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_response_uses_server_codec(with_real: bool) -> None:

    class ReplyCodec(DefaultCodec):
        async def encode(
            self, msg: Any, serializer: Any = None
        ) -> tuple[bytes, str | None]:
            return await super().encode(f"server:{msg}", serializer)

    context = zmq.asyncio.Context()
    routes = {"rpc": "inproc://server-codec"}
    client = ZMQBroker(endpoint_aliases=routes, zmq_context=context)
    server = ZMQBroker(
        endpoint_aliases=routes,
        zmq_context=context,
        codec=ReplyCodec(),
    )

    @server.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
    async def handle(value: str) -> str:
        return value

    try:
        async with TestZMQBroker(client, server, with_real=with_real):
            response = await client.request("hello", "rpc")
            assert await response.decode() == "server:hello"
    finally:
        await client.stop()
        await server.stop()
        context.term()
