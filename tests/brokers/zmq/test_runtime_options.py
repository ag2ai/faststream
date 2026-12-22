import asyncio

import pytest
import zmq
import zmq.asyncio

from faststream.exceptions import FeatureNotSupportedException, IncorrectState, SetupError
from faststream.zmq import ZMQBroker
from faststream.zmq.config import TransportConfig, ZMQPattern, resolve_aliases
from faststream.zmq.runtime import ZMQConnection

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


class TestConnectionOptions:
    async def test_invalid_options_and_conflicting_routes_preserve_external_context(
        self,
    ) -> None:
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

    async def test_bind_rollback_and_thread_ownership(self) -> None:
        context = zmq.asyncio.Context()
        peer = context.socket(zmq.PULL)
        peer.bind("inproc://rollback")
        runtime = ZMQConnection(
            resolve_aliases({"a": "inproc://rollback"}), context=context
        )
        try:
            with pytest.raises(zmq.ZMQError):
                runtime.socket("a", "subscriber")
            peer.unbind("inproc://rollback")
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


class TestNativeSockets:
    async def test_native_request_socket_ownership(self) -> None:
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

    async def test_native_subscription_without_prefix(self) -> None:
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
                await peer.send_multipart([b"orders", b"hello"])
                if await receiver.poll(10):
                    return await receiver.recv_multipart()

        try:
            assert await asyncio.wait_for(exchange(), 2) == [b"orders", b"hello"]
        finally:
            peer.close(0)
            runtime.close()

    @pytest.mark.parametrize(
        ("pattern", "bind"),
        (
            pytest.param(ZMQPattern.PUSH_PULL, False, id="push"),
            pytest.param(ZMQPattern.PUB_SUB, False, id="pub"),
            pytest.param(ZMQPattern.REQ_REP, True, id="bound-req"),
        ),
    )
    async def test_native_request_constraints(
        self, pattern: ZMQPattern, bind: bool
    ) -> None:
        runtime = ZMQConnection({
            "rpc": TransportConfig(
                endpoint="inproc://invalid-req", pattern=pattern, publisher_bind=bind
            )
        })
        try:
            with pytest.raises(FeatureNotSupportedException, match="req_rep"):
                runtime.socket("rpc", "request")
            if pattern == ZMQPattern.REQ_REP:
                with pytest.raises(FeatureNotSupportedException, match="publisher_bind"):
                    runtime.socket("rpc", "publisher")
        finally:
            runtime.close()


class TestThreadOwnership:
    async def test_cross_thread_publish_preserves_routes(self) -> None:
        address = "inproc://other-thread"
        broker = ZMQBroker()
        async with broker:

            def publish() -> None:
                asyncio.run(broker.publish("hello", address, topic="test"))

            with pytest.raises(IncorrectState, match="owning thread"):
                await asyncio.to_thread(publish)
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("hello", address, timeout=0.01)

    @pytest.mark.parametrize(
        "target",
        (
            pytest.param("broker", id="broker"),
            pytest.param("subscriber", id="subscriber"),
            pytest.param("connection", id="connection"),
            pytest.param("async_close", id="async-close"),
        ),
    )
    async def test_cross_thread_shutdown(self, target: str) -> None:
        address = "inproc://thread"
        broker = ZMQBroker()
        subscriber = broker.subscriber(address)
        async with broker:
            await broker.start()
            connection = await broker.connect()
            socket = connection.socket(address, "subscriber")

            def stop() -> None:
                if target == "broker":
                    asyncio.run(broker.stop())
                elif target == "subscriber":
                    asyncio.run(subscriber.stop())
                elif target == "connection":
                    connection.close()
                else:
                    asyncio.run(connection.aclose())

            with pytest.raises(IncorrectState, match="owning thread"):
                await asyncio.to_thread(stop)
            assert broker.running
            assert subscriber.running
            assert not socket.closed
            await broker.publish("next", address)
            message = await subscriber.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "next"
