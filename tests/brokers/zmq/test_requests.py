import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import Mock, patch

import pytest
import zmq
import zmq.asyncio

from faststream._internal.parser import DefaultCodec
from faststream.exceptions import IncorrectState, SetupError
from faststream.middlewares import BaseMiddleware
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.annotations import Socket
from faststream.zmq.config import ZMQPattern
from faststream.zmq.message import ZMQMessage, ZMQRawMessage
from faststream.zmq.parser import ZMQCodec

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestRequestReply:
    @pytest.mark.connected()
    async def test_rpc_and_concurrent_clients(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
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
    async def test_error_then_success(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
        broker = ZMQBroker(endpoint_aliases={"rpc": endpoint}, zmq_context=context)

        @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(value: int) -> Any:
            if value == 0:
                msg = "failure"
                raise ValueError(msg)
            if value == 1:
                return object()
            return value

        async def fail_request(value: int | str, old: zmq.asyncio.Socket) -> None:
            closed = asyncio.Event()
            close = old.close

            def signal_close(linger: int | None = None) -> None:
                close(linger)
                closed.set()

            with patch.object(old, "close", signal_close):
                request = asyncio.create_task(broker.request(value, "rpc", timeout=2))
                try:
                    await asyncio.wait_for(closed.wait(), 1)
                    assert not request.done()
                finally:
                    request.cancel()
                    await asyncio.gather(request, return_exceptions=True)

        try:
            await broker.start()
            connection = await broker.connect()
            for value in (0, 1, "invalid"):
                await fail_request(value, connection.socket("rpc", "subscriber"))
                response = await broker.request(2, "rpc", timeout=2)
                assert await response.decode() == 2
        finally:
            await broker.stop()
            context.term()

    @pytest.mark.connected()
    async def test_timeout_cancellation_and_late_reply(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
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
            assert (
                await (await broker.request("fast", "rpc", timeout=2)).decode() == "fast"
            )
            entered.clear()
            release.clear()
            task = asyncio.create_task(broker.request("slow", "rpc", timeout=2))
            await asyncio.wait_for(entered.wait(), 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            release.set()
            assert (
                await (await broker.request("again", "rpc", timeout=2)).decode()
                == "again"
            )
        finally:
            release.set()
            await broker.stop()
            context.term()


class TestPeerInteroperability:
    @pytest.mark.connected()
    async def test_native_req_rep(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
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

    async def test_fake_rpc_failure_then_success(self) -> None:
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
            assert (
                await response.decode(),
                response.headers,
                response.correlation_id,
            ) == (
                "Hi!",
                {},
                "",
            )

    @pytest.mark.connected()
    async def test_native_rep_peer(self, endpoint: str) -> None:
        context = zmq.asyncio.Context()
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


class TestRequestOptions:
    @pytest.mark.connected()
    async def test_no_server_and_no_reply(self) -> None:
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
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    @pytest.mark.parametrize(
        "scope",
        (
            pytest.param("broker", id="broker"),
            pytest.param("router", id="router"),
            pytest.param("subscriber", id="subscriber"),
            pytest.param("decoder", id="decoder"),
        ),
    )
    async def test_response_uses_server_codec(self, with_real: bool, scope: str) -> None:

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
            codec=ReplyCodec() if scope == "broker" else ZMQCodec(),
        )
        router = server.router(
            "rpc",
            pattern=ZMQPattern.REQ_REP,
            codec=ReplyCodec() if scope in {"router", "decoder"} else None,
        )

        @router.subscriber(
            codec=ReplyCodec() if scope == "subscriber" else None,
            decoder=ZMQCodec().decode if scope == "decoder" else None,
        )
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


class TestReplyRecovery:
    @pytest.mark.connected()
    async def test_rpc_retries_busy_address_after_close(
        self, endpoint: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        broker = ZMQBroker(endpoint_aliases={"rpc": endpoint})
        bind = zmq.asyncio.Socket.bind
        rebound = asyncio.Event()
        busy = asyncio.Event()
        released = asyncio.Event()

        def rebind(socket: zmq.asyncio.Socket, address: str) -> None:
            if not released.is_set():
                busy.set()
                raise zmq.ZMQError(zmq.EADDRINUSE)
            bind(socket, address)
            rebound.set()

        seen: list[Socket] = []

        async def handle(body: str, socket: Socket) -> str:
            seen.append(socket)
            if body == "close":
                socket.close(0)
            return body

        broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()(handle)
        broker.router(endpoint, pattern=ZMQPattern.REQ_REP).subscriber()(handle)

        async with broker:
            await broker.start()
            connection = await broker.connect()
            old = connection.socket("rpc", "subscriber")
            monkeypatch.setattr(zmq.asyncio.Socket, "bind", rebind)
            request = asyncio.create_task(broker.request("close", "rpc", timeout=2))
            try:
                await asyncio.wait_for(busy.wait(), 1)
                for name in ("rpc", endpoint):
                    with pytest.raises(IncorrectState, match="recovering"):
                        connection.socket(name, "subscriber")
                connect = zmq.asyncio.Socket.connect
                with patch.object(
                    zmq.asyncio.Socket, "connect", autospec=True, side_effect=connect
                ) as opened:
                    with pytest.raises(asyncio.TimeoutError):
                        await broker.request("expired", endpoint, timeout=0.01)
                    opened.assert_not_called()
                following = asyncio.create_task(broker.request("next", "rpc", timeout=2))
                await asyncio.sleep(0.01)
                assert not following.done()
            finally:
                released.set()
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)
            await asyncio.wait_for(rebound.wait(), 1)
            new = connection.socket(endpoint, "subscriber")
            assert old.closed
            assert not new.closed
            assert connection.socket("rpc", "subscriber") is new
            assert await (await following).decode() == "next"
            response = await broker.request("again", "rpc", timeout=2)
            assert await response.decode() == "again"
            assert seen == [old, new, new]

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "error",
        (pytest.param(zmq.EADDRINUSE, id="busy"), pytest.param(zmq.EINVAL, id="invalid")),
    )
    async def test_rpc_reports_failed_recovery(
        self,
        error: int,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        address = "inproc://failed-recovery"
        expected = f"Failed to restore ZeroMQ REP socket for {address!r}"
        recovery_failed = asyncio.Event()

        class RecoveryFilter(logging.Filter):
            def filter(self, record: logging.LogRecord) -> bool:
                if record.getMessage() == expected:
                    recovery_failed.set()
                return True

        broker = ZMQBroker(
            endpoint_aliases={"rpc": address}, logger=logging.getLogger(__name__)
        )
        subscriber = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        shared = broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        manual = broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        independent = broker.router(
            "inproc://independent", pattern=ZMQPattern.REQ_REP
        ).subscriber()

        async def handle(socket: Socket) -> None:
            socket.close(0)

        subscriber(handle)
        shared(handle)

        @independent
        async def echo(body: str) -> str:
            return body

        async with broker:
            await broker.start()
            assert (subscriber.running, shared.running, manual.running) == (
                True,
                True,
                True,
            )
            bind = Mock(side_effect=zmq.ZMQError(error))
            monkeypatch.setattr(zmq.asyncio.Socket, "bind", bind)
            with caplog.filtering(RecoveryFilter()):
                with pytest.raises(asyncio.TimeoutError):
                    await broker.request("close", address, timeout=0.2)
                await asyncio.wait_for(recovery_failed.wait(), timeout=2)
            assert expected in caplog.messages
            assert (subscriber.running, shared.running, manual.running) == (
                False,
                False,
                False,
            )
            response = await broker.request("next", "inproc://independent", timeout=1)
            assert await response.decode() == "next"
            if error == zmq.EADDRINUSE:
                assert bind.call_count > 1
            else:
                bind.assert_called_once_with(address)


class TestConcurrentRequests:
    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="fake"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_requests_rotate_between_shared_receivers(
        self, with_real: bool
    ) -> None:
        address = "inproc://shared-rpc"
        broker = ZMQBroker(endpoint_aliases={"rpc": address})

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def direct(body: str) -> str:
            return "direct"

        @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        async def alias(body: str) -> str:
            return "alias"

        async with TestZMQBroker(broker, with_real=with_real) as client:
            replies = [
                await (await client.request("hello", name, timeout=1)).decode()
                for name in ("rpc", address, "rpc", address)
            ]
            assert set(replies[:2]) == {"alias", "direct"}
            assert replies[2:] == replies[:2]

    @pytest.mark.connected()
    async def test_request_limit_survives_restart_on_another_event_loop(self) -> None:
        address = "inproc://restart-rpc"
        broker = ZMQBroker(max_requests=1)

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            return body

        async def run() -> None:
            async with broker:
                await broker.start()
                responses = await asyncio.gather(
                    broker.request("one", address, timeout=1),
                    broker.request("two", address, timeout=1),
                )
                assert [await response.decode() for response in responses] == [
                    "one",
                    "two",
                ]

        def restart() -> None:
            loop = asyncio.SelectorEventLoop()
            try:
                loop.run_until_complete(run())
            finally:
                loop.close()

        await run()
        await asyncio.to_thread(restart)

    async def test_fake_publisher_finds_server_registered_after_client(self) -> None:
        address = "inproc://late-server"
        client, server = ZMQBroker(), ZMQBroker()
        publisher = client.router(address, pattern=ZMQPattern.REQ_REP).publisher()

        @server.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            return body.upper()

        async with TestZMQBroker(client, server):
            assert await (await publisher.request("hello")).decode() == "HELLO"
            handle.mock.assert_called_once_with("hello")

    async def test_fake_requests_serialize_across_clients(self) -> None:
        address = "inproc://serial"
        first, second, server = ZMQBroker(), ZMQBroker(), ZMQBroker()
        active = peak = 0

        @server.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            nonlocal active, peak
            active += 1
            peak = max(active, peak)
            await asyncio.sleep(0)
            active -= 1
            return body

        async with TestZMQBroker(first, second, server):
            await asyncio.gather(
                first.request("a", address), second.request("b", address)
            )
            assert peak == 1


class TestReplyLifecycle:
    @pytest.mark.connected()
    async def test_shutdown_waits_for_reply_encoding(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        class ReplyCodec(DefaultCodec):
            async def encode(
                self, msg: Any, serializer: Any = None
            ) -> tuple[bytes, str | None]:
                started.set()
                await release.wait()
                return await super().encode(msg, serializer)

        address = "inproc://graceful-rpc"
        context = zmq.asyncio.Context()
        server = ZMQBroker(zmq_context=context, codec=ReplyCodec(), graceful_timeout=1)
        client = ZMQBroker(zmq_context=context)

        @server.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            return body

        try:
            async with server, client:
                await server.start()
                request = asyncio.create_task(client.request("hello", address, timeout=2))
                await asyncio.wait_for(started.wait(), 1)
                asyncio.get_running_loop().call_later(0.03, release.set)
                await server.stop()
                assert await (await request).decode() == "hello"
        finally:
            release.set()
            context.term()

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        ("pattern", "cancel_ready"),
        (
            pytest.param(ZMQPattern.REQ_REP, True, id="cancel-rep"),
            pytest.param(ZMQPattern.PUSH_PULL, True, id="cancel-pull"),
            pytest.param(ZMQPattern.REQ_REP, False, id="invalid-rep"),
        ),
    )
    async def test_manual_cancel_ready_or_invalid_frames(
        self, pattern: ZMQPattern, cancel_ready: bool
    ) -> None:
        address = "inproc://manual-rep"
        broker = ZMQBroker()
        receiver = broker.router(address, pattern=pattern).subscriber()
        pull = pattern == ZMQPattern.PUSH_PULL
        async with broker:
            await broker.start()
            connection = await broker.connect()
            with connection.context.socket(zmq.PUSH if pull else zmq.REQ) as peer:
                peer.linger = 0
                peer.connect(address)
                if cancel_ready:
                    original = connection.socket(address, "subscriber")
                    receive = original.recv_multipart
                    waiting = asyncio.Event()

                    def cancel_on_delivery() -> Any:
                        future = asyncio.ensure_future(receive())
                        future.add_done_callback(lambda _: pending.cancel())
                        waiting.set()
                        return future

                    with patch.object(
                        original, "recv_multipart", side_effect=cancel_on_delivery
                    ):
                        pending = asyncio.create_task(receiver.get_one(timeout=1))
                        await asyncio.wait_for(waiting.wait(), 1)
                        await peer.send(b"first")
                        with pytest.raises(asyncio.CancelledError):
                            await pending
                    if pull:
                        message = await receiver.get_one(timeout=0)
                        assert message is not None
                        assert await message.decode() == "first"
                        assert await receiver.get_one(timeout=0) is None
                        return
                else:
                    await peer.send_multipart([b"a", b"b"])
                    with pytest.raises(ValueError, match="frame count"):
                        await receiver.get_one(timeout=1)
            request = asyncio.create_task(broker.request("hello", address, timeout=1))
            try:
                message = await receiver.get_one(timeout=0.5)
                assert message is not None
                socket = message.raw_message.socket
                assert socket is not None
                await socket.send(b"world")
                assert await (await request).decode() == "world"
            finally:
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="fake"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_custom_parser_keeps_reply_socket(self, with_real: bool) -> None:
        address = "inproc://custom-parser"
        broker = ZMQBroker()

        async def parser(raw: ZMQRawMessage) -> ZMQMessage:
            return ZMQMessage(raw_message=raw, body=raw.frames[-1].upper())

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber(parser=parser)
        async def handle(body: str) -> str:
            return body

        async with TestZMQBroker(broker, with_real=with_real):
            response = await broker.request("hello", address, timeout=1)
            assert await response.decode() == "HELLO"

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="fake"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_cancelled_handler_allows_next_request(self, with_real: bool) -> None:
        address = "inproc://cancelled-reply"
        broker = ZMQBroker()

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            if body == "cancel":
                raise asyncio.CancelledError
            return body

        async with TestZMQBroker(broker, with_real=with_real):
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("cancel", address, timeout=0.05)
            response = await broker.request("hello", address, timeout=1)
            assert await response.decode() == "hello"


class TestRequestPublisher:
    @pytest.mark.connected()
    async def test_real_request_publisher_without_server_times_out(self) -> None:
        broker = ZMQBroker()
        publisher = broker.router(
            "inproc://missing", pattern=ZMQPattern.REQ_REP
        ).publisher()
        async with TestZMQBroker(broker, with_real=True):
            with pytest.raises(asyncio.TimeoutError):
                await publisher.request("hello", timeout=0.05)

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="fake"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_router_codec_encodes_publications_and_requests(
        self, with_real: bool
    ) -> None:
        class PrefixCodec(DefaultCodec):
            async def encode(
                self, msg: Any, serializer: Any = None
            ) -> tuple[bytes, str | None]:
                return await super().encode(f"encoded-{msg}", serializer)

        broker = ZMQBroker(codec=ZMQCodec())
        push = broker.router("inproc://push", codec=PrefixCodec()).publisher()
        rpc = broker.router(
            "inproc://rpc", pattern=ZMQPattern.REQ_REP, codec=PrefixCodec()
        ).publisher()
        seen: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        @broker.subscriber("inproc://push")
        async def consume(body: str) -> None:
            seen.set_result(body)

        @broker.router("inproc://rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return body

        async with TestZMQBroker(broker, with_real=with_real):
            await push.publish("one")
            assert await asyncio.wait_for(seen, 1) == "encoded-one"
            assert await (await rpc.request("two", timeout=1)).decode() == b"encoded-two"


class TestServerShutdown:
    @pytest.mark.connected()
    async def test_rep_system_exit_stops_application(self) -> None:
        address = "inproc://exit"
        broker = ZMQBroker()
        receiver = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        app = Mock()
        broker.config.context.set_global("app", app)

        @receiver
        async def shutdown(body: str) -> None:
            raise SystemExit

        async with broker:
            await broker.start()
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("stop", address, timeout=0.1)
            app.exit.assert_called_once_with()
            assert not receiver.running

    @pytest.mark.connected()
    async def test_working_rep_after_test_broker(self) -> None:
        address = "inproc://still-running"
        broker = ZMQBroker()
        receiver = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()

        @receiver
        async def echo(body: str) -> str:
            return body

        async with broker:
            await broker.start()
            async with TestZMQBroker(broker):
                assert await (await broker.request("fake", address)).decode() == "fake"
            assert receiver.running
            response = await broker.request("real", address, timeout=1)
            assert await response.decode() == "real"

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "manual", (pytest.param(False, id="handler"), pytest.param(True, id="manual"))
    )
    async def test_shared_rep_stop_waits_for_recovery(self, manual: bool) -> None:
        address = "inproc://shared-timeout"
        broker = ZMQBroker(graceful_timeout=0.01)
        router = broker.router(address, pattern=ZMQPattern.REQ_REP)
        slow = router.subscriber()
        started = asyncio.Event()

        @slow
        async def block(body: str) -> str:
            started.set()
            await asyncio.Event().wait()
            return body

        async with broker:
            await broker.start()
            pending = asyncio.create_task(broker.request("first", address, timeout=1))
            try:
                await asyncio.wait_for(started.wait(), 1)
                fast = router.subscriber()

                if not manual:

                    @fast
                    async def echo(body: str) -> str:
                        return body

                await fast.start()
                connection = await broker.connect()
                original = connection.socket(address, "subscriber")
                await asyncio.wait_for(slow.stop(), 1)
                assert original.closed
                if manual:
                    next_request = asyncio.create_task(
                        broker.request("next", address, timeout=1)
                    )
                    try:
                        message = await fast.get_one(timeout=0.5)
                        assert message is not None
                        assert message.raw_message.socket is not None
                        await message.raw_message.socket.send(b"next")
                        assert await (await next_request).decode() == "next"
                    finally:
                        next_request.cancel()
                        await asyncio.gather(next_request, return_exceptions=True)
                    return
                response = await broker.request("next", address, timeout=1)
                assert await response.decode() == "next"
            finally:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)


class TestClientShutdown:
    @pytest.mark.connected()
    async def test_publish_during_restart(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()

        class SlowCodec(DefaultCodec):
            async def encode(
                self, msg: Any, serializer: Any = None
            ) -> tuple[bytes, str | None]:
                started.set()
                await release.wait()
                return await super().encode(msg, serializer)

        address = "inproc://publish-restart"
        broker = ZMQBroker(codec=SlowCodec())
        receiver = broker.subscriber(address)
        async with broker:
            await broker.start()
            pending = asyncio.create_task(broker.publish("old", address))
            await asyncio.wait_for(started.wait(), 1)
            await broker.stop()
            await broker.start()
            release.set()
            with pytest.raises(IncorrectState, match="closed"):
                await pending
            await broker.publish("new", address)
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == b"new"

    @pytest.mark.connected()
    async def test_blocked_publish_shutdown(self) -> None:
        address = "inproc://blocked-publish"
        async with ZMQBroker(socket_options={zmq.SNDHWM: 1}) as broker:
            await broker.publish("first", address)
            pending = asyncio.create_task(broker.publish("second", address))
            await asyncio.sleep(0)
            assert not pending.done()
            await broker.stop()
            with pytest.raises(IncorrectState, match="closed"):
                await pending

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "cancel", (pytest.param(True, id="cancel"), pytest.param(False, id="shutdown"))
    )
    async def test_request_shutdown(self, cancel: bool) -> None:
        address = "inproc://shutdown-request"
        with zmq.asyncio.Context() as context, context.socket(zmq.REP) as peer:
            peer.bind(address)
            async with ZMQBroker(zmq_context=context) as broker:
                request = asyncio.create_task(broker.request("hello", address, timeout=1))
                assert await asyncio.wait_for(peer.recv(), 1) == b"hello"
                if cancel:
                    request.cancel()
                await broker.stop()
                with pytest.raises(asyncio.CancelledError if cancel else IncorrectState):
                    await request
                assert request.cancelled() is cancel


class TestPatternConflicts:
    @pytest.mark.connected()
    async def test_pattern_change_during_encoding(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()

        class SlowCodec(DefaultCodec):
            async def encode(
                self, msg: Any, serializer: Any = None
            ) -> tuple[bytes, str | None]:
                started.set()
                await release.wait()
                return await super().encode(msg, serializer)

        endpoint = "inproc://encoding"
        async with ZMQBroker(codec=SlowCodec()) as broker:
            request = asyncio.create_task(broker.request("hello", endpoint, timeout=0.5))
            await asyncio.wait_for(started.wait(), 1)
            broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
            release.set()
            with pytest.raises(SetupError, match="Conflicting"):
                await request

    @pytest.mark.connected()
    async def test_active_request_pattern(self, endpoint: str) -> None:
        with zmq.asyncio.Context() as context, context.socket(zmq.REP) as peer:
            peer.bind(endpoint)
            async with ZMQBroker(zmq_context=context) as broker:
                request = asyncio.create_task(
                    broker.request("hello", endpoint, timeout=1)
                )
                try:
                    assert await asyncio.wait_for(peer.recv(), 1) == b"hello"
                    with pytest.raises(SetupError, match="pending"):
                        broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
                    await peer.send(b"done")
                    assert await (await request).decode() == "done"
                    assert endpoint not in broker.config.routes
                    broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
                finally:
                    request.cancel()
                    await asyncio.gather(request, return_exceptions=True)

    @pytest.mark.connected()
    async def test_pending_request_blocks_incompatible_receiver(self) -> None:
        address = "inproc://pending-rpc"
        broker = ZMQBroker()
        async with broker:
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("hello", address, timeout=0.02)
            with pytest.raises(SetupError, match="pending"):
                await broker.subscriber(address).start()
            receiver = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
            await receiver.start()
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "hello"

    @pytest.mark.connected()
    async def test_change_pattern_after_late_reply(self) -> None:
        address = "inproc://change-pattern"
        with zmq.asyncio.Context() as context:
            async with ZMQBroker(zmq_context=context) as client:
                with pytest.raises(asyncio.TimeoutError):
                    await client.request("old", address, timeout=0.01)
                with context.socket(zmq.REP) as peer:
                    peer.bind(address)
                    assert await asyncio.wait_for(peer.recv(), 1) == b"old"
                    await peer.send(b"stale")
                    peer.unbind(address)
                with context.socket(zmq.PULL) as receiver:
                    receiver.bind(address)
                    await client.publish("new", address)
                    assert await asyncio.wait_for(receiver.recv(), 1) == b"new"


class TestRequestDestinations:
    async def test_req_rep_decorator(self) -> None:
        broker = ZMQBroker()
        rpc = broker.router("inproc://rpc", pattern=ZMQPattern.REQ_REP)
        with pytest.raises(SetupError, match="request"):

            @broker.subscriber("inproc://jobs")
            @rpc.publisher()
            async def handler(body: str) -> str:
                return body

    @pytest.mark.connected()
    async def test_transient_request_destinations(self) -> None:
        broker = ZMQBroker()
        publisher = broker.router("inproc://rpc", pattern=ZMQPattern.REQ_REP).publisher()
        async with broker:
            await broker.start()
            connection = await broker.connect()
            routes = dict(connection.routes)
            for request in (broker.request, publisher.request):
                for i in range(10):
                    with pytest.raises(asyncio.TimeoutError):
                        await request(
                            "ping",
                            endpoint=f"inproc://missing-{i}",
                            timeout=0 if i else 0.02,
                        )
            assert connection.routes == routes
            assert broker.config.routes == routes


class TestReplyErrors:
    @pytest.mark.connected()
    async def test_application_error_preserves_queued_requests(self) -> None:
        address = "inproc://rpc-errors"
        broker = ZMQBroker()

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(value: str) -> dict[str, str]:
            if value == "invalid":
                return {"error": "invalid value"}
            return {"result": value}

        async with broker:
            await broker.start()
            replies = await asyncio.gather(
                *(
                    broker.request(value, address, timeout=1)
                    for value in ("invalid", "a", "b")
                )
            )
            assert [await reply.decode() for reply in replies] == [
                {"error": "invalid value"},
                {"result": "a"},
                {"result": "b"},
            ]


class TestManualReply:
    @pytest.mark.connected()
    async def test_skip_manual_rep(self) -> None:
        class Skip(BaseMiddleware):
            async def consume_scope(
                self, call_next: Callable[..., Awaitable[Any]], msg: Any
            ) -> Any:
                if await msg.decode() == "skip":
                    return None
                return await call_next(msg)

        broker = ZMQBroker(middlewares=(Skip,))
        address = "inproc://skip"
        receiver = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async with broker:
            await broker.start()
            connection = await broker.connect()
            with connection.context.socket(zmq.REQ) as peer:
                peer.linger = 0
                peer.connect(address)
                await peer.send(b"skip")
                assert await receiver.get_one(timeout=0.5) is None
            with connection.context.socket(zmq.REQ) as peer:
                peer.linger = 0
                peer.connect(address)
                await peer.send(b"next")
                message = await receiver.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == "next"
                assert message.raw_message.socket is not None
                await message.raw_message.socket.send(b"ok")
                assert await asyncio.wait_for(peer.recv(), 1) == b"ok"

    @pytest.mark.connected()
    async def test_exclusive_rep_parser(self) -> None:
        address = "inproc://exclusive-parse"
        broker = ZMQBroker()
        router = broker.router(address, pattern=ZMQPattern.REQ_REP)
        parsing, release = asyncio.Event(), asyncio.Event()

        async def parse(raw: ZMQRawMessage) -> ZMQMessage:
            parsing.set()
            await release.wait()
            msg = "invalid request"
            raise ValueError(msg)

        manual = router.subscriber(parser=parse)
        async with broker:
            await broker.start()
            request = asyncio.create_task(broker.request("first", address, timeout=1))
            read = asyncio.create_task(manual.get_one())
            try:
                await asyncio.wait_for(parsing.wait(), 1)
                other = router.subscriber()

                @other
                async def echo(body: str) -> str:
                    return body

                with pytest.raises(SetupError, match="manual read"):
                    await other.start()
                release.set()
                with pytest.raises(ValueError, match="invalid request"):
                    await read
                await other.start()
                response = await broker.request("second", address, timeout=1)
                assert await response.decode() == "second"
                assert manual.running
                assert other.running
            finally:
                release.set()
                request.cancel()
                await asyncio.gather(read, request, return_exceptions=True)

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "reply", (pytest.param(False, id="no-reply"), pytest.param(True, id="reply"))
    )
    async def test_manual_rep_handoff(self, reply: bool) -> None:
        address = "inproc://rep-handoff"
        broker = ZMQBroker()
        router = broker.router(address, pattern=ZMQPattern.REQ_REP)
        manual = router.subscriber()
        async with broker:
            await broker.start()
            request = asyncio.create_task(broker.request("first", address, timeout=1))
            try:
                message = await manual.get_one(timeout=0.5)
                assert message is not None
                socket = message.raw_message.socket
                assert socket is not None
                other = router.subscriber()

                @other
                async def echo(body: str) -> str:
                    return body

                with pytest.raises(SetupError, match="reply"):
                    await other.start()
                with pytest.raises(SetupError, match="reply"):
                    await manual.get_one(timeout=0)
                if reply:
                    await socket.send(b"done")
                    assert await (await request).decode() == "done"
                    await other.start()
                    await manual.stop()
                    assert not socket.closed
                else:
                    await manual.stop()
                    assert socket.closed
                    await other.start()
                response = await broker.request("second", address, timeout=1)
                assert await response.decode() == "second"
            finally:
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)

    @pytest.mark.connected()
    async def test_manual_stop_during_retry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        address = "inproc://manual-retry"
        broker = ZMQBroker()
        manual = broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        busy = asyncio.Event()
        bind = zmq.asyncio.Socket.bind

        def rebind(socket: zmq.asyncio.Socket, endpoint: str) -> None:
            if not busy.is_set():
                busy.set()
                raise zmq.ZMQError(zmq.EADDRINUSE)
            bind(socket, endpoint)

        async with broker:
            await broker.start()
            connection = await broker.connect()
            with connection.context.socket(zmq.REQ) as peer:
                peer.connect(address)
                monkeypatch.setattr(zmq.asyncio.Socket, "bind", rebind)
                await peer.send_multipart([b"invalid", b"frames"])
                read = asyncio.create_task(manual.get_one(timeout=1))
                await asyncio.wait_for(busy.wait(), 1)
                await manual.stop()
                with pytest.raises(ValueError, match="frame count"):
                    await read
            assert not manual.running
            with connection.context.socket(zmq.REP) as probe:
                probe.bind(address)
                probe.unbind(address)
            assert await manual.get_one(timeout=0) is None


class TestInprocRequests:
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "limit",
        (
            pytest.param(1, id="limit-1"),
            pytest.param(2, id="limit-2"),
            pytest.param(1000, id="limit-1000"),
        ),
    )
    async def test_missing_inproc_requests(self, limit: int) -> None:
        address = "inproc://missing-peer"

        async def echo(peer: zmq.asyncio.Socket) -> None:
            while True:
                body = await asyncio.wait_for(peer.recv(), 1)
                await peer.send(body)
                if body == b"next":
                    break

        async def timeouts(client: ZMQBroker) -> None:
            for _ in range(32):
                with pytest.raises(asyncio.TimeoutError):
                    await client.request("missing", address, timeout=0.005)

        with zmq.asyncio.Context() as context:
            context.set(zmq.MAX_SOCKETS, 16)
            with context.socket(zmq.REP) as peer:
                async with ZMQBroker(
                    zmq_context=context, socket_options={zmq.SNDHWM: limit}
                ) as broker:
                    try:
                        await timeouts(broker)
                        with context.socket(zmq.PULL) as unrelated:
                            unrelated.bind("inproc://still-available")
                    finally:
                        peer.bind(address)
                    _, response = await asyncio.gather(
                        echo(peer), broker.request("next", address, timeout=1)
                    )
                    assert await response.decode() == "next"

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "reply", (pytest.param(True, id="reply"), pytest.param(False, id="no-reply"))
    )
    async def test_restart_after_delayed_bind(self, reply: bool) -> None:
        address = "inproc://late-bind"
        with zmq.asyncio.Context() as context:
            async with ZMQBroker(zmq_context=context) as client:
                with pytest.raises(asyncio.TimeoutError):
                    await client.request("old", address, timeout=0.01)
                with context.socket(zmq.REP) as peer:
                    peer.bind(address)
                    assert await asyncio.wait_for(peer.recv(), 1) == b"old"
                    if reply:
                        await peer.send(b"stale")
                    peer.unbind(address)
                with context.socket(zmq.REP) as replacement:
                    replacement.bind(address)
                    if not reply:
                        connection = await client.connect()
                        connection.reset_publisher(address)

                    async def respond() -> None:
                        assert await asyncio.wait_for(replacement.recv(), 0.3) == b"new"
                        await replacement.send(b"fresh")

                    _, response = await asyncio.gather(
                        respond(), client.request("new", address, timeout=0.2)
                    )
                    assert await response.decode() == "fresh"

    @pytest.mark.connected()
    async def test_external_inproc_rep_restart(self) -> None:
        address = "inproc://restart-peer"
        with zmq.asyncio.Context() as context:
            async with ZMQBroker(zmq_context=context) as client:
                server = ZMQBroker(zmq_context=context)

                @server.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
                async def echo(body: str) -> str:
                    if body == "first":
                        raise ValueError(body)
                    return body

                async with server:
                    await server.start()
                    with pytest.raises(asyncio.TimeoutError):
                        await client.request("first", address, timeout=0.05)
                    response = await client.request("second", address, timeout=1)
                    assert await response.decode() == "second"

    @pytest.mark.connected()
    async def test_restart_full_inproc(self) -> None:
        address = "inproc://full-restart"
        with zmq.asyncio.Context() as context:
            async with ZMQBroker(
                zmq_context=context, socket_options={zmq.SNDHWM: 1}
            ) as client:
                with context.socket(zmq.REP) as peer:
                    peer.setsockopt(zmq.RCVHWM, 1)
                    peer.bind(address)
                    for _ in range(3):
                        with pytest.raises(asyncio.TimeoutError):
                            await client.request("first", address, timeout=0.01)
                    peer.unbind(address)
                with context.socket(zmq.REP) as replacement:
                    replacement.bind(address)
                    request = asyncio.create_task(
                        client.request("next", address, timeout=1)
                    )
                    try:
                        assert await asyncio.wait_for(replacement.recv(), 0.5) == b"next"
                        await replacement.send(b"done")
                        assert await (await request).decode() == "done"
                    finally:
                        request.cancel()
                        await asyncio.gather(request, return_exceptions=True)

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "max_requests",
        (pytest.param(1, id="max-requests-1"), pytest.param(100, id="max-requests-100")),
    )
    async def test_distinct_unbound_inproc(self, max_requests: int) -> None:
        addresses = [f"inproc://unbound-{i}" for i in range(12)]

        async def check_limit(broker: ZMQBroker) -> None:
            for i, address in enumerate(addresses):
                error = (
                    asyncio.TimeoutError if i < min(max_requests, 2) else IncorrectState
                )
                with pytest.raises(error):
                    await broker.request("missing", address, timeout=0.005)

        with zmq.asyncio.Context() as context:
            context.set(zmq.MAX_SOCKETS, 8)
            with context.socket(zmq.REP) as peer:
                async with ZMQBroker(
                    zmq_context=context, max_requests=max_requests
                ) as broker:
                    try:
                        await check_limit(broker)
                        with context.socket(zmq.PULL) as unrelated:
                            unrelated.bind("inproc://available")
                    finally:
                        for address in addresses:
                            peer.bind(address)
                    with pytest.raises(asyncio.TimeoutError):
                        await broker.request("retry", addresses[-1], timeout=0.01)

    @pytest.mark.connected()
    async def test_missing_peer_across_restarts(self, queue: str) -> None:
        address = f"inproc://{queue}"

        async def request_missing(client: ZMQBroker) -> None:
            with pytest.raises(asyncio.TimeoutError):
                await client.request("missing", address, timeout=0.01)

        with zmq.asyncio.Context() as context:
            context.set(zmq.MAX_SOCKETS, 8)
            with context.socket(zmq.REP) as peer:
                client = ZMQBroker(zmq_context=context, max_requests=1)
                try:
                    for _ in range(12):
                        async with client:
                            await request_missing(client)
                    with context.socket(zmq.PULL) as unrelated:
                        unrelated.bind(f"inproc://other-{queue}")
                finally:
                    peer.bind(address)

                async def echo() -> None:
                    while True:
                        body = await asyncio.wait_for(peer.recv(), 1)
                        await peer.send(body)
                        if body == b"next":
                            return

                async with client:
                    _, response = await asyncio.gather(
                        echo(), client.request("next", address, timeout=1)
                    )
                    assert await response.decode() == "next"

    @pytest.mark.connected()
    async def test_local_requests_do_not_limit_external(self) -> None:
        local = "inproc://local"
        external = "inproc://external"
        entered, release = asyncio.Event(), asyncio.Event()
        with zmq.asyncio.Context() as context:
            context.set(zmq.MAX_SOCKETS, 8)
            broker = ZMQBroker(zmq_context=context, max_requests=4)

            @broker.router(local, pattern=ZMQPattern.REQ_REP).subscriber()
            async def hold(body: str) -> str:
                entered.set()
                await release.wait()
                return body

            async def reply(peer: zmq.asyncio.Socket) -> None:
                await peer.send(await asyncio.wait_for(peer.recv(), 1))

            with context.socket(zmq.REP) as peer:
                peer.bind(external)
                async with broker:
                    await broker.start()
                    tasks = [
                        asyncio.create_task(broker.request("local", local, timeout=2))
                        for _ in range(2)
                    ]
                    try:
                        await asyncio.wait_for(entered.wait(), 1)
                        _, response = await asyncio.gather(
                            reply(peer), broker.request("external", external, timeout=1)
                        )
                        assert await response.decode() == "external"
                    finally:
                        release.set()
                        await asyncio.gather(*tasks)
