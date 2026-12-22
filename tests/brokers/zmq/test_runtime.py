import asyncio
import sys
import tempfile
from uuid import uuid4

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import resolve_aliases
from faststream.zmq.runtime import ZMQConnection

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


class TestNativeTransport:
    @pytest.mark.parametrize(
        "transport", (pytest.param("tcp", id="tcp"), pytest.param("inproc", id="inproc"))
    )
    async def test_native_exchange(self, transport: str) -> None:
        context = zmq.asyncio.Context()
        peer = context.socket(zmq.PULL)
        if transport == "tcp":
            port = peer.bind_to_random_port("tcp://127.0.0.1")
            endpoint = f"tcp://127.0.0.1:{port}"
        else:
            endpoint = f"inproc://{uuid4()}"
            peer.bind(endpoint)
        runtime = ZMQConnection(resolve_aliases({"test": endpoint}), context=context)
        try:
            sock = runtime.socket("test", "publisher")
            await asyncio.wait_for(sock.send_multipart([b"hello"]), 1)
            assert await asyncio.wait_for(peer.recv_multipart(), 1) == [b"hello"]
            runtime.close()
            assert not context.closed
            with pytest.raises(IncorrectState):
                runtime.socket("test", "publisher")
        finally:
            runtime.close()
            peer.close(0)
            context.term()

    async def test_bind_failure_and_timeout(self) -> None:
        runtime = ZMQConnection(
            resolve_aliases({"a": "inproc://a", "b": "tcp://127.0.0.1:1"}),
            send_timeout=0.02,
        )
        try:
            runtime.socket("a", "subscriber")
            peer = runtime.context.socket(zmq.PULL)
            try:
                with pytest.raises(zmq.ZMQError):
                    peer.bind("inproc://a")
            finally:
                peer.close(0)
            with pytest.raises(zmq.Again):
                await runtime.socket("b", "publisher").send_multipart([b"no peer"])
            with pytest.raises(SetupError):
                runtime.socket("unknown", "publisher")
            receive = asyncio.ensure_future(
                runtime.socket("a", "subscriber").recv_multipart()
            )
            receive.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive
        finally:
            runtime.close()
        assert runtime.context.closed

    async def test_inproc_context_isolation(self) -> None:
        endpoint = f"inproc://{uuid4()}"
        first = ZMQConnection(resolve_aliases({"a": endpoint}))
        second = ZMQConnection(resolve_aliases({"a": endpoint}))
        try:
            first.socket("a", "subscriber")
            await second.socket("a", "publisher").send_multipart([b"isolated"])
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(
                    first.socket("a", "subscriber").recv_multipart(), 0.02
                )
        finally:
            first.close()
            second.close()

    @pytest.mark.skipif(
        sys.platform == "win32", reason="IPC requires Unix domain sockets"
    )
    async def test_ipc_peer(self) -> None:
        with tempfile.TemporaryDirectory(
            prefix="faststream-zmq-", dir="/tmp"
        ) as directory:
            endpoint = f"ipc://{directory}/peer.sock"
            runtime = ZMQConnection(resolve_aliases({"test": endpoint}))
            peer_context = zmq.asyncio.Context()
            peer = peer_context.socket(zmq.PUSH)
            try:
                receiver = runtime.socket("test", "subscriber")
                peer.connect(endpoint)
                await peer.send_multipart([b"hello"])
                assert await asyncio.wait_for(receiver.recv_multipart(), 1) == [b"hello"]
            finally:
                runtime.close()
                peer.close(0)
                peer_context.term()
