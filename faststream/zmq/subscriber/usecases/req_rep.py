import asyncio
import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import anyio
import zmq
from typing_extensions import override

from faststream.exceptions import StopConsume
from faststream.zmq.message import ZMQMessage, ZMQRawMessage, ZMQReply
from faststream.zmq.publisher.fake import ZMQReplyPublisher

from .basic import ZMQSubscriber

if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.zmq.runtime import ZMQConnection
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig


class ReqRepSubscriber(ZMQSubscriber):
    __slots__ = ("_reply_done",)

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        super().__init__(config, specification, calls)
        self._reply_done: asyncio.Event | None = None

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
    async def _deliver(self, frames: list[bytes]) -> None:
        if not self.running:
            return
        self._socket = self._outer_config.connection.socket(
            self.destination, "subscriber"
        )
        raw = ZMQRawMessage(frames=frames, topic=self.topic, socket=self._socket)
        self._reply_done = asyncio.Event()
        try:
            await self._reply(raw)
        finally:
            self._reply_done.set()
            self._reply_done = None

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
    async def _stop_listener(self, connection: "ZMQConnection") -> None:
        if self._reply_done is not None and connection.has_shared_receiver(
            self.destination
        ):
            await self._reply_done.wait()
        await super()._stop_listener(connection)

    @override
    async def _parse_one(self, raw: ZMQRawMessage) -> ZMQMessage | None:
        message = None
        try:
            message = await super()._parse_one(raw)
            return message
        finally:
            if (
                message is None
                and self._socket is not None
                and self._socket is raw.socket
            ):
                with anyio.CancelScope(shield=True):
                    self._socket = await self._outer_config.connection.recover_receiver(
                        self.destination
                    )
