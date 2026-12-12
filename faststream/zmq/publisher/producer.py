import asyncio
from typing import TYPE_CHECKING

from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException
from faststream.zmq.config import ZMQPattern, message_topic
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.parser import ZMQCodec, ZMQParser, encode_frames, validate_metadata
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream.zmq.broker.config import ZMQBrokerConfig


class ZMQProducer(ProducerProto[ZMQPublishCommand]):
    __slots__ = (
        "_decoder",
        "_parser",
        "_request_limiter",
        "codec",
        "config",
    )

    def __init__(self, config: "ZMQBrokerConfig") -> None:
        self.config = config
        self._request_limiter = asyncio.Semaphore(config.max_requests)
        self.codec = config.broker_codec or ZMQCodec()
        parser = ZMQParser()
        self._parser = ParserComposition(config.broker_parser, parser.parse_message)
        self._decoder = ParserComposition(config.broker_decoder, self.codec.decode)

    async def build_message(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        route = self.config.route(cmd.route)
        validate_metadata(cmd.headers, cmd.correlation_id)
        body, _ = await self.codec.encode(cmd.body, self.config.fd_config._serializer)
        return ZMQRawMessage(
            frames=encode_frames(
                body,
                topic=message_topic(cmd.route),
                has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
            ),
            topic=message_topic(cmd.route),
            has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
        )

    @override
    async def publish(self, cmd: ZMQPublishCommand) -> None:
        route = self.config.connection.route(cmd.route)
        if route.pattern == ZMQPattern.REQ_REP:
            msg = "Use request() for a req_rep route"
            raise FeatureNotSupportedException(msg)
        raw = await self.build_message(cmd)
        await self.config.connection.socket(cmd.route, "publisher").send_multipart(
            raw.frames
        )

    @override
    async def request(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        route = self.config.route(cmd.route)
        if route.pattern != ZMQPattern.REQ_REP or route.publisher_bind:
            msg = "request() requires req_rep with publisher_bind=False"
            raise FeatureNotSupportedException(msg)

        async def exchange() -> ZMQRawMessage:
            async with self._request_limiter:
                raw = await self.build_message(cmd)
                connection = self.config.connection
                socket = connection.socket(cmd.route, "request")
                try:
                    await socket.send_multipart(raw.frames)
                    frames = await socket.recv_multipart()
                    return ZMQRawMessage(
                        frames=frames,
                        topic=message_topic(cmd.route),
                    )
                finally:
                    connection.release(socket)

        return await asyncio.wait_for(exchange(), timeout=cmd.timeout)

    @override
    async def publish_batch(self, cmd: ZMQPublishCommand) -> None:
        msg = "ZeroMQ multipart is one message; batch publishing is not supported"
        raise FeatureNotSupportedException(msg)
