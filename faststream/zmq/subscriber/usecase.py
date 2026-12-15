import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Sequence
from typing import TYPE_CHECKING, Any, cast

import anyio
import zmq
import zmq.asyncio
from typing_extensions import override

from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.utils import process_msg
from faststream.exceptions import StopConsume
from faststream.zmq.config import Destination, ZMQPattern, message_topic
from faststream.zmq.message import ZMQMessage, ZMQRawMessage, ZMQReply
from faststream.zmq.parser import ZMQParser
from faststream.zmq.publisher.fake import ZMQReplyPublisher
from faststream.zmq.subscriber.queue import ManualQueue

if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.types import CustomCallable, Decoder, Parser
    from faststream.message import StreamMessage
    from faststream.zmq.broker.config import ZMQBrokerConfig
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig
    from faststream.zmq.testing import ManualReceiver


class ZMQSubscriber(SubscriberUsecase[ZMQRawMessage]):
    __slots__ = (
        "_active_calls",
        "_delivery",
        "_endpoint",
        "_parsers",
        "_pending_pull",
        "_pull_started",
        "_queue",
        "_reply_done",
        "_socket",
        "_test_receiver",
    )
    _outer_config: "ZMQBrokerConfig"

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        self._test_receiver: ManualReceiver | None = None
        self._active_calls = 0
        self._delivery: asyncio.Future[Any] | None = None
        self._reply_done: asyncio.Event | None = None
        self._endpoint = config.endpoint
        self._parsers: dict[int, Parser[ZMQRawMessage, StreamMessage[Any]]] = {}
        self._pending_pull: ZMQRawMessage | None = None
        self._pull_started: asyncio.Event
        self._queue: ManualQueue | None = None
        self._socket: zmq.asyncio.Socket | None = None
        parser = ZMQParser()
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)

    @property
    def topic(self) -> str:
        return message_topic(self.destination)

    @property
    def destination(self) -> Destination:
        return self._endpoint.destination(self._outer_config.prefix)

    def prepare(self) -> None:
        self._outer_config.configure_endpoint(
            self._endpoint, role="subscriber", prefix=self._outer_config.prefix
        )

    @override
    def _get_parser_and_decoder(
        self,
        item_parser: "CustomCallable | None" = None,
        item_decoder: "CustomCallable | None" = None,
    ) -> tuple[
        "Parser[ZMQRawMessage, StreamMessage[Any]]", "Decoder[StreamMessage[Any]]"
    ]:
        parser, decoder = super()._get_parser_and_decoder(item_parser, item_decoder)

        key = id(
            item_parser or self._call_options.parser or self._outer_config.broker_parser
        )
        if key in self._parsers:
            return self._parsers[key], decoder

        async def parse_message(raw: ZMQRawMessage) -> "StreamMessage[Any]":
            message = await parser(raw)
            if raw.reply is not None:
                message.reply_to = raw.topic
            message.correlation_id = ""
            return message

        self._parsers[key] = parse_message
        return parse_message, decoder

    @override
    def _make_response_publisher(
        self, message: "StreamMessage[ZMQRawMessage]"
    ) -> Sequence["PublisherProto"]:
        reply = message.raw_message.reply
        if reply is None:
            return ()
        return (
            ZMQReplyPublisher(
                self._outer_config.producer,
                self.topic,
                reply,
                self._call_options.codec or self._outer_config.outbound_codec,
            ),
        )

    @override
    def get_log_context(
        self, message: "StreamMessage[ZMQRawMessage] | None"
    ) -> dict[str, str]:
        return {"topic": self.topic, "message_id": getattr(message, "message_id", "")}

    @override
    async def start(self) -> None:
        if self.running and self._socket is not None:
            if self._active_calls != len(self.calls):
                self.prepare()
                self._build_fastdepends_model()
                self._open_receiver()
            return
        self.prepare()
        try:
            await super().start()
            self._pull_started = asyncio.Event()
            self._open_receiver()
            self._post_start()
        except BaseException:
            await self.stop()
            raise

    def _open_receiver(self) -> None:
        connection = self._outer_config.connection
        self._socket = connection.register_subscriber(self.destination, self.stop)
        if self.calls and self._queue is not None:
            self._queue.close()
            self._queue = None
        elif (
            not self.calls
            and self._endpoint.pattern == ZMQPattern.PUB_SUB
            and self._queue is None
        ):
            self._queue = ManualQueue(int(self._socket.getsockopt(zmq.RCVHWM)))
        if self.calls or self._queue is not None:
            connection.listen(self.destination, self._deliver)
        self._active_calls = len(self.calls)

    async def _deliver(self, frames: list[bytes]) -> None:
        if not self.running and self._queue is None:
            return
        pattern = self._endpoint.pattern
        if pattern == ZMQPattern.REQ_REP:
            self._socket = self._outer_config.connection.socket(
                self.destination, "subscriber"
            )
        pub_sub = pattern == ZMQPattern.PUB_SUB
        raw = ZMQRawMessage(
            frames=frames,
            topic=frames[0].decode(errors="replace")
            if pub_sub and frames
            else self.topic,
            subscription=self.topic if pub_sub else None,
            socket=self._socket,
            has_topic_frame=pub_sub,
        )
        if self._queue is not None:
            self._queue.deliver(raw)
        elif pattern == ZMQPattern.REQ_REP:
            self._reply_done = asyncio.Event()
            try:
                await self._reply(raw)
            finally:
                self._reply_done.set()
                self._reply_done = None
        else:
            if pattern == ZMQPattern.PUSH_PULL:
                self._pending_pull = raw
                self._pull_started.clear()
            result = await self._run_delivery(self.consume_dispatcher.dispatch(raw))
            if isinstance(result, Exception) and self.running:
                raise result
            if self._pending_pull is raw:
                await self._pull_started.wait()

    @override
    async def consume(self, msg: ZMQRawMessage) -> Any:
        if self._pending_pull is msg:
            self._pending_pull = None
            self._pull_started.set()
        return await super().consume(msg)

    async def _run_delivery(self, call: Awaitable[Any]) -> Any:
        task = self._delivery = asyncio.ensure_future(call)
        try:
            results = await asyncio.gather(task, return_exceptions=True)
            return results[0]
        finally:
            self._delivery = None

    async def _receive(self) -> ZMQRawMessage | None:
        if self._test_receiver is not None:
            return await self._test_receiver.receive()
        if self._queue is not None:
            return await self._queue.receive()
        frames = await self._outer_config.connection.receive(self.destination)
        if frames is None:
            return None
        return ZMQRawMessage(frames=frames, topic=self.topic, socket=self._socket)

    async def process_request(self, raw: ZMQRawMessage) -> ZMQRawMessage | None:
        reply = raw.reply = raw.reply or ZMQReply(socket=raw.socket)

        async def handle_request() -> None:
            try:
                await self.process_message(raw)
            except SystemExit:
                await self.stop(blocking=False)
                if app := self._outer_config.context.get("app"):
                    app.exit()

        result = await self._run_delivery(handle_request())
        if isinstance(result, BaseException):
            self._outer_config.logger.log(
                "ZeroMQ request failed", log_level=logging.ERROR, exc_info=result
            )
        if isinstance(result, StopConsume):
            await self.stop(blocking=False)
        return reply.response

    async def _reply(self, raw: ZMQRawMessage) -> None:
        if await self.process_request(raw) is not None:
            return
        try:
            self._socket = await self._outer_config.connection.recover_receiver(
                self.destination
            )
        except zmq.ZMQError as exc:
            self._outer_config.logger.log(
                f"Failed to restore ZeroMQ REP socket for {self.destination!r}",
                log_level=logging.ERROR,
                exc_info=exc,
            )

    @override
    async def stop(self, blocking: bool = True) -> None:
        if (connection := self._outer_config._connection) is not None:
            connection._check_owner()
        await super().stop(blocking)

    @override
    async def _stop_receiving(self) -> None:
        connection = self._outer_config._connection
        if connection is not None and self._socket is not None:
            connection.unlisten(self.destination, self._deliver)
            if self._pending_pull is not None:
                connection.return_pending(self.destination, self._pending_pull.frames)
                self._pending_pull = None
                self._pull_started.set()
                if self._delivery is not None:
                    self._delivery.cancel()

    @override
    async def _close_transport(self) -> None:
        if self._test_receiver is not None:
            self._test_receiver.close()
        connection = self._outer_config._connection
        if self._delivery is not None:
            self._delivery.cancel()
        if connection is not None and self._socket is not None:
            connection.unregister_subscriber(self.destination, self.stop)
            if self._reply_done is not None and connection.has_shared_receiver(
                self.destination
            ):
                await self._reply_done.wait()
            await connection.stop_listener(self.destination)
        if self._queue is not None:
            self._queue.close()
            self._queue = None
        self._socket = None

    @override
    async def get_one(self, *, timeout: float = 5.0) -> ZMQMessage | None:
        assert not self.calls, "get_one() cannot compete with registered handlers"
        if self._test_receiver is not None:
            with self._test_receiver.manual_read():
                return await self._get_one(timeout)
        connection = self._outer_config.connection
        connection._check_open()
        if self._socket is None or self._socket.closed:
            self.prepare()
            self._open_receiver()
        if self._queue is not None:
            return await self._get_one(timeout)
        with connection.manual_read(self.destination):
            return await self._get_one(timeout)

    async def _get_one(self, timeout: float) -> ZMQMessage | None:
        raw = None
        with anyio.move_on_after(timeout):
            try:
                raw = await self._receive()
            except zmq.Again:
                return None
        if raw is None:
            return None
        message = None
        try:
            parser, decoder = self._get_parser_and_decoder()
            message = await process_msg(
                msg=raw,
                middlewares=(
                    m(raw, context=self._outer_config.context)
                    for m in self._broker_middlewares
                ),
                parser=parser,
                decoder=decoder,
            )
        finally:
            if (
                message is None
                and self._endpoint.pattern == ZMQPattern.REQ_REP
                and self._socket is not None
                and self._socket is raw.socket
            ):
                with anyio.CancelScope(shield=True):
                    self._socket = await self._outer_config.connection.recover_receiver(
                        self.destination
                    )
        return cast("ZMQMessage | None", message)

    @override
    async def __aiter__(self) -> AsyncIterator[ZMQMessage]:
        assert not self.calls, "Iteration cannot compete with registered handlers"
        while True:
            receiver = self._test_receiver
            message = await self.get_one()
            socket = self._socket
            if message is not None:
                yield message
            elif receiver is None and socket is not None and not socket.closed:
                await asyncio.sleep(0.01)
            if receiver is not None:
                if receiver is not self._test_receiver or receiver.closed:
                    return
            elif self._socket is None or self._socket is not socket:
                return
