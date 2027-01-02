import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from faststream.exceptions import SetupError
from faststream.middlewares import BaseMiddleware
from faststream.response.publish_type import PublishType
from faststream.zmq import ZMQBroker, ZMQPattern
from faststream.zmq.message import ZMQMessage, ZMQRawMessage
from faststream.zmq.parser import ZMQCodec
from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    LocalMiddlewareTestcase,
    MiddlewaresOrderTestcase,
)
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


_broker_modes = pytest.mark.parametrize(
    "with_real",
    (
        pytest.param(False, id="fake"),
        pytest.param(True, marks=pytest.mark.connected, id="real"),
    ),
)


class TestMiddleware(ZMQMemoryTestcaseConfig, LocalMiddlewareTestcase):
    pass


class TestExceptionMiddleware(ZMQMemoryTestcaseConfig, ExceptionMiddlewareTestcase):
    pass


class TestMiddlewareOrder(ZMQMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    @staticmethod
    async def publish_to_router(broker: ZMQBroker, queue: str) -> None:
        await broker.publish(None, queue, topic=queue)


@_broker_modes
class TestMiddlewareRouting(ZMQMemoryTestcaseConfig):
    async def test_reply_middleware(self, with_real: bool) -> None:
        seen: list[tuple[PublishType, ZMQPattern]] = []

        class ChangeReply(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                seen.append((cmd.publish_type, cmd.pattern))
                if cmd.publish_type == PublishType.REPLY:
                    cmd.body = cmd.body.upper()
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(ChangeReply,))
        address = "inproc://reply"

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            return body

        async with self.patch_broker(broker, with_real=with_real):
            response = await broker.request("hello", address, timeout=1)
            assert seen == [
                (PublishType.REQUEST, ZMQPattern.REQ_REP),
                (PublishType.REPLY, ZMQPattern.REQ_REP),
            ]
            assert await response.decode() == "HELLO"

    @pytest.mark.parametrize(
        "pub_sub", (pytest.param(False, id="push-pull"), pytest.param(True, id="pub-sub"))
    )
    async def test_middleware_redirect(self, with_real: bool, pub_sub: bool) -> None:
        class Redirect(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                cmd.destination = "b"
                return await call_next(cmd)

        broker = self.get_broker(
            endpoint_aliases={"a": "inproc://a", "b": "inproc://b"},
            middlewares=(Redirect,),
            send_timeout=0.1,
        )
        done = asyncio.Event()
        if pub_sub:
            bus = broker.router("inproc://bus", pattern=ZMQPattern.PUB_SUB)
            receiver = bus.subscriber("b")
            publisher = bus.publisher("a")
        else:
            receiver = broker.subscriber("b")
            publisher = broker.publisher("a")

        @receiver
        async def handle(body: str) -> None:
            done.set()

        async with self.patch_broker(broker, with_real=with_real):
            await publish_until(lambda: publisher.publish("hello"), done)


@_broker_modes
class TestMessageParsing(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "pub_sub", (pytest.param(False, id="push-pull"), pytest.param(True, id="pub-sub"))
    )
    async def test_custom_parser_pipeline(self, with_real: bool, pub_sub: bool) -> None:
        async def parser(raw: ZMQRawMessage) -> ZMQMessage:
            return ZMQMessage(raw_message=raw, body=raw.frames[-1].upper())

        broker = self.get_broker()
        pattern = ZMQPattern.PUB_SUB if pub_sub else ZMQPattern.PUSH_PULL
        router = broker.router("inproc://input", pattern=pattern)
        publisher = router.publisher()
        done = asyncio.Event()

        @router.subscriber(parser=parser)
        @broker.publisher("inproc://output")
        async def forward(body: str) -> str:
            return body

        @broker.subscriber("inproc://output")
        async def output(body: str) -> None:
            assert body == "HELLO"
            done.set()

        async with self.patch_broker(broker, with_real=with_real):
            await publish_until(lambda: publisher.publish("hello"), done)

    async def test_router_response_options(self, with_real: bool) -> None:
        seen: list[str] = []

        class ObserveReply(BaseMiddleware):
            async def consume_scope(
                self, call_next: Callable[..., Awaitable[Any]], msg: Any
            ) -> Any:
                seen.append(await msg.decode())
                return await call_next(msg)

        async def parser(raw: ZMQRawMessage) -> ZMQMessage:
            return ZMQMessage(raw_message=raw, body=raw.frames[-1].upper())

        async def decoder(msg: ZMQMessage) -> str:
            return f"reply-{msg.body.decode()}"

        broker = self.get_broker()
        address = "inproc://response-options"
        publisher = broker.router(
            address,
            pattern=ZMQPattern.REQ_REP,
            parser=parser,
            decoder=decoder,
            middlewares=(ObserveReply,),
        ).publisher()

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return body

        async with self.patch_broker(broker, with_real=with_real):
            response = await publisher.request("hello", timeout=1)
            assert response.correlation_id == ""
            assert seen == ["reply-HELLO"]
            assert await response.decode() == "reply-HELLO"
            assert await (await broker.request("hello", address)).decode() == "hello"

    async def test_independent_frames(self, with_real: bool) -> None:
        broker = self.get_broker()
        router = broker.router("inproc://frames", pattern=ZMQPattern.PUB_SUB)
        done = asyncio.Event()
        results: list[str] = []

        async def parse(raw: ZMQRawMessage) -> ZMQMessage:
            return ZMQMessage(raw_message=raw, body=raw.frames.pop())

        @router.subscriber("orders", parser=parse)
        @router.subscriber("orders.", parser=parse)
        async def consume(body: str) -> None:
            results.append(body)
            if len(results) >= 2:
                done.set()

        publisher = router.publisher("orders.new")
        async with self.patch_broker(broker, with_real=with_real):
            await publish_until(lambda: publisher.publish("hello"), done)
            assert results[:2] == ["hello", "hello"]

    async def test_composed_request_parser(self, with_real: bool) -> None:
        parsed: list[bytes] = []

        async def parser(
            raw: ZMQRawMessage, original: Callable[[ZMQRawMessage], Awaitable[ZMQMessage]]
        ) -> ZMQMessage:
            message = await original(raw)
            parsed.append(message.body)
            message.correlation_id = "custom"
            message.reply_to = ""
            return message

        broker = self.get_broker(parser=parser)
        address = "inproc://composed-parser"

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return body.upper()

        async with self.patch_broker(broker, with_real=with_real):
            response = await broker.request("hello", address, timeout=1)
            assert await response.decode() == "HELLO"
            assert response.correlation_id == ""
            assert parsed == [b"hello", b"HELLO"]

    async def test_custom_response_metadata(self, with_real: bool) -> None:
        async def parser(raw: ZMQRawMessage) -> ZMQMessage:
            return ZMQMessage(raw_message=raw, body=raw.frames[-1])

        broker = self.get_broker(parser=parser)
        address = "inproc://custom-response"

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return body

        async with self.patch_broker(broker, with_real=with_real):
            response = await broker.request("hello", address)
            assert response.correlation_id == ""

    async def test_response_only_parser(self, with_real: bool) -> None:
        async def parser(raw: ZMQRawMessage) -> ZMQMessage:
            assert raw.frames[-1].startswith(b"reply-")
            return ZMQMessage(raw_message=raw, body=raw.frames[-1][6:])

        broker = self.get_broker()
        address = "inproc://response-only"
        publisher = broker.router(
            address, pattern=ZMQPattern.REQ_REP, parser=parser
        ).publisher()

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return f"reply-{body}"

        async with self.patch_broker(broker, with_real=with_real):
            response = await publisher.request("hello", timeout=1)
            assert await response.decode() == "hello"
            publisher.mock.assert_called_once_with("hello")


@_broker_modes
class TestRequestProcessing(ZMQMemoryTestcaseConfig):
    async def test_cancel_keeps_processing_request(self, with_real: bool) -> None:
        broker = self.get_broker()
        address = "inproc://late-client"
        started = asyncio.Event()
        release = asyncio.Event()
        finished: list[str] = []

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            if body == "first":
                started.set()
                await release.wait()
            finished.append(body)
            return body

        async with self.patch_broker(broker, with_real=with_real):
            task = asyncio.create_task(broker.request("first", address))
            try:
                await asyncio.wait_for(started.wait(), 1)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                second = asyncio.create_task(broker.request("second", address, timeout=1))
                await asyncio.sleep(0.01)
                assert not second.done()
            finally:
                release.set()
            assert await (await second).decode() == "second"
            assert finished == ["first", "second"]

    @pytest.mark.parametrize(
        "local_codec",
        (pytest.param(True, id="local-codec"), pytest.param(False, id="local-decoder")),
    )
    async def test_subscriber_decoding(self, with_real: bool, local_codec: bool) -> None:
        async def decode(msg: ZMQMessage) -> str:
            return msg.body.decode().upper()

        broker = (
            self.get_broker(decoder=decode)
            if local_codec
            else self.get_broker(codec=ZMQCodec())
        )
        address = "inproc://decoding"
        result: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        @broker.subscriber(
            address,
            codec=ZMQCodec() if local_codec else None,
            decoder=None if local_codec else decode,
        )
        async def consume(body: str) -> None:
            result.set_result(body)

        async with self.patch_broker(broker, with_real=with_real):
            await broker.publish("hello", address)
            assert await asyncio.wait_for(result, 1) == (
                "hello" if local_codec else "HELLO"
            )

    async def test_parallel_limit(self, with_real: bool) -> None:
        broker = self.get_broker(max_requests=1)
        first, second = "inproc://first", "inproc://second"
        started = asyncio.Event()
        release = asyncio.Event()

        @broker.router(first, pattern=ZMQPattern.REQ_REP).subscriber()
        async def block(body: str) -> str:
            started.set()
            await release.wait()
            return body

        @broker.router(second, pattern=ZMQPattern.REQ_REP).subscriber()
        async def echo(body: str) -> str:
            return body

        async with self.patch_broker(broker, with_real=with_real):
            task = asyncio.create_task(broker.request("one", first, timeout=2))
            try:
                await asyncio.wait_for(started.wait(), 1)
                with pytest.raises(asyncio.TimeoutError):
                    await broker.request("blocked", second, timeout=0.05)
            finally:
                release.set()
                await task
            assert await (await broker.request("two", second)).decode() == "two"


@_broker_modes
class TestCodecRecording(ZMQMemoryTestcaseConfig):
    async def test_codec_recording(self, with_real: bool) -> None:
        class PrefixCodec(ZMQCodec):
            async def encode(
                self, msg: Any, serializer: Any = None
            ) -> tuple[bytes, str | None]:
                return (f"encoded:{msg}".encode(), None)

            async def decode(self, msg: Any) -> str:
                return str(msg.body.decode().removeprefix("encoded:"))

        broker = self.get_broker()
        router = broker.router("inproc://recording", codec=PrefixCodec())
        publisher = router.publisher()
        done = asyncio.Event()

        @router.subscriber()
        async def consume(body: str) -> None:
            assert body == "hello"
            done.set()

        async with self.patch_broker(broker, with_real=with_real):
            await publisher.publish("hello")
            await asyncio.wait_for(done.wait(), 1)
            publisher.mock.assert_called_once_with("hello")


@_broker_modes
class TestMiddlewareDestinations(ZMQMemoryTestcaseConfig):
    async def test_cannot_redirect_push_to_pub(self, with_real: bool) -> None:
        class Redirect(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                cmd.destination = "bus"
                return await call_next(cmd)

        broker = self.get_broker(
            endpoint_aliases={"bus": "inproc://bus"},
            middlewares=(Redirect,),
        )
        publisher = broker.publisher("inproc://jobs")

        @broker.router("bus", pattern=ZMQPattern.PUB_SUB).subscriber()
        async def handle(body: str) -> None:
            pass

        async with self.patch_broker(broker, with_real=with_real):
            with pytest.raises(SetupError, match="pattern"):
                await publisher.publish("private")
            handle.mock.assert_not_called()

    async def test_reply_before_downstream(self, with_real: bool) -> None:
        broker = self.get_broker()
        address = "inproc://rpc"
        release = asyncio.Event()
        entered = asyncio.Event()
        done = asyncio.Event()

        @broker.router(address, pattern=ZMQPattern.REQ_REP).subscriber()
        @broker.publisher("inproc://slow")
        async def echo(body: str) -> str:
            return body

        @broker.subscriber("inproc://slow")
        async def slow(body: str) -> None:
            entered.set()
            await release.wait()
            done.set()

        async with self.patch_broker(broker, with_real=with_real):
            try:
                response = await broker.request("hello", address, timeout=0.5)
                assert await response.decode() == "hello"
                await asyncio.wait_for(entered.wait(), 1)
                assert not done.is_set()
            finally:
                release.set()
            await asyncio.wait_for(done.wait(), 1)
