import asyncio
import logging
from collections.abc import AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, cast

import zmq
import zmq.asyncio
from typing_extensions import override

from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.utils import process_msg
from faststream.exceptions import StopConsume
from faststream.zmq.config import Destination, ZMQPattern, message_topic
from faststream.zmq.message import ZMQMessage, ZMQRawMessage
from faststream.zmq.parser import ZMQParser, encode_frames, validate_metadata

if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.zmq.broker.config import ZMQBrokerConfig
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig


class ZMQSubscriber(SubscriberUsecase[ZMQRawMessage]):
    __slots__ = ("_endpoint", "_socket")
    _outer_config: "ZMQBrokerConfig"

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        self._endpoint = config.endpoint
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
    def _make_response_publisher(
        self, message: "StreamMessage[ZMQRawMessage]"
    ) -> Sequence["PublisherProto"]:
        return ()

    @override
    def get_log_context(
        self, message: "StreamMessage[ZMQRawMessage] | None"
    ) -> dict[str, str]:
        return {"topic": self.topic, "message_id": getattr(message, "message_id", "")}

    @override
    async def start(self) -> None:
        self.prepare()
        await super().start()
        self._outer_config.route(self.destination)
        self._socket = self._outer_config.connection.socket(
            self.destination, "subscriber"
        )
        if self.calls:
            self._outer_config.connection.listen(self.destination, self._deliver)
        self._post_start()

    async def _deliver(self, frames: list[bytes]) -> None:
        if not self.running:
            return
        route = self._outer_config.connection.route(self.destination)
        if route.pattern == ZMQPattern.REQ_REP:
            self._socket = self._outer_config.connection.socket(
                self.destination, "subscriber"
            )
        raw = ZMQRawMessage(
            frames=frames,
            topic=self.topic,
            socket=self._socket,
            has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
        )
        if route.pattern == ZMQPattern.REQ_REP:
            await self._reply(raw)
        else:
            await self.consume_dispatcher.dispatch(raw)

    async def _receive(self) -> ZMQRawMessage:
        if self._socket is None:
            self.prepare()
            self._outer_config.route(self.destination)
            self._socket = self._outer_config.connection.socket(
                self.destination, "subscriber"
            )
        frames = await self._socket.recv_multipart()
        route = self._outer_config.connection.route(self.destination)
        return ZMQRawMessage(
            frames=frames,
            topic=self.topic,
            socket=self._socket,
            has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
        )

    async def _reply(self, raw: ZMQRawMessage) -> None:
        try:
            result = await self.process_message(raw)
            if self._no_reply:
                self._socket = self._outer_config.connection.recover_receiver(
                    self.destination
                )
                return
            producer = self._outer_config.producer
            validate_metadata(result.headers, result.correlation_id)
            body, _ = await producer.codec.encode(
                result.body, self._outer_config.fd_config._serializer
            )
            frames = encode_frames(body, topic=self.topic)
        except Exception as exc:
            self._outer_config.logger.log(
                "ZeroMQ request handler failed", log_level=logging.ERROR, exc_info=exc
            )
            self._socket = self._outer_config.connection.recover_receiver(
                self.destination
            )
            if isinstance(exc, StopConsume):
                await self.stop(blocking=False)
            return
        assert self._socket is not None
        try:
            await self._socket.send_multipart(frames)
        except zmq.ZMQError:
            self._socket = self._outer_config.connection.recover_receiver(
                self.destination
            )

    @override
    async def _close_transport(self) -> None:
        if self._outer_config._connection is not None:
            await self._outer_config.connection.unlisten(self.destination, self._deliver)
        self._socket = None

    @override
    async def get_one(self, *, timeout: float = 5.0) -> ZMQMessage | None:
        assert not self.calls, "get_one() cannot compete with registered handlers"
        try:
            raw = await asyncio.wait_for(self._receive(), timeout)
        except (asyncio.TimeoutError, zmq.Again):
            return None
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

        return cast("ZMQMessage | None", message)

    @override
    async def __aiter__(self) -> AsyncIterator[ZMQMessage]:
        assert not self.calls, "Iteration cannot compete with registered handlers"
        while True:
            message = await self.get_one()
            if message is not None:
                yield message
