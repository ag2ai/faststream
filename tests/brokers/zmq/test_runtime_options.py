import asyncio

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import TransportConfig, ZMQPattern, resolve_aliases
from faststream.zmq.runtime import ZMQConnection

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


async def test_invalid_options_and_conflicting_routes_preserve_external_context() -> None:
    context = zmq.asyncio.Context()
    try:
        for kwargs in (
            {"send_timeout": -1},
            {"socket_options": {zmq.LINGER: -1}},
            {"socket_options": {zmq.SNDTIMEO: -1}},
        ):
            with pytest.raises(SetupError):
                ZMQConnection({}, context=context, **kwargs)
        with pytest.raises(SetupError):
            ZMQConnection(
                {
                    "a": TransportConfig(endpoint="inproc://duplicate"),
                    "b": TransportConfig(
                        endpoint="inproc://duplicate", pattern=ZMQPattern.REQ_REP
                    ),
                },
                context=context,
            )
        assert not context.closed
    finally:
        context.term()


async def test_bind_rollback_and_thread_ownership() -> None:
    context = zmq.asyncio.Context()
    peer = context.socket(zmq.PULL)
    peer.bind("inproc://rollback")
    runtime = ZMQConnection(resolve_aliases({"a": "inproc://rollback"}), context=context)
    try:
        with pytest.raises(zmq.ZMQError):
            runtime.socket("a", "subscriber")
        peer.close(0)
        receiver = runtime.socket("a", "subscriber")
        with pytest.raises(IncorrectState):
            await asyncio.to_thread(runtime.socket, "a", "publisher")
        sender = runtime.socket("a", "publisher")
        await sender.send_multipart([b"hello"])
        assert await asyncio.wait_for(receiver.recv_multipart(), 1) == [b"hello"]
    finally:
        runtime.close()
        peer.close(0)
        context.term()


async def test_native_request_socket_ownership() -> None:
    runtime = ZMQConnection({
        "rpc": TransportConfig(
            endpoint="inproc://request-socket", pattern=ZMQPattern.REQ_REP
        )
    })
    try:
        request = runtime.socket("rpc", "request")
        runtime.release(request)
        assert request.closed
    finally:
        runtime.close()


async def test_native_prefix_subscription() -> None:
    runtime = ZMQConnection({
        "a": TransportConfig(
            endpoint="inproc://native-prefix", pattern=ZMQPattern.PUB_SUB
        )
    })
    peer = runtime.context.socket(zmq.PUB)
    receiver = runtime.socket("a", "subscriber")
    peer.connect("inproc://native-prefix")

    async def exchange() -> list[bytes]:
        while True:
            await peer.send_multipart([b"ab", b"hello"])
            if await receiver.poll(10):
                return await receiver.recv_multipart()

    try:
        assert await asyncio.wait_for(exchange(), 2) == [b"ab", b"hello"]
    finally:
        peer.close(0)
        runtime.close()
