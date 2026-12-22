import asyncio
from typing import TYPE_CHECKING

import zmq
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException
from faststream.response.publish_type import PublishType
from faststream.zmq.config import (
    EndpointOptions,
    TransportConfig,
    ZMQPattern,
    address_of,
    message_topic,
)
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.parser import (
    ZMQCodec,
    ZMQParser,
    encode_frames,
    validate_metadata,
    with_zmq_metadata,
)
from faststream.zmq.response import ZMQPublishCommand
from faststream.zmq.runtime import wait_for_socket

if TYPE_CHECKING:
    from faststream._internal.types import AsyncCallable
    from faststream.zmq.broker.config import ZMQBrokerConfig


def configure_response(
    producer: ProducerProto[ZMQPublishCommand], config: "ZMQBrokerConfig"
) -> None:
    parser = ParserComposition(config.broker_parser, ZMQParser.parse_message)
    producer._parser = (
        with_zmq_metadata(parser) if parser.custom_func is not None else parser
    )
    producer._decoder = ParserComposition(
        config.broker_decoder, (config.broker_codec or producer.codec).decode
    )


class ZMQProducer(ProducerProto[ZMQPublishCommand]):
    __slots__ = (
        "_decoder",
        "_parser",
        "codec",
        "config",
    )
    _parser: "AsyncCallable"
    _decoder: "AsyncCallable"

    def __init__(self, config: "ZMQBrokerConfig") -> None:
        self.config = config
        self.codec = config.broker_codec or ZMQCodec()
        configure_response(self, config)

    def _route(self, cmd: ZMQPublishCommand) -> TransportConfig:
        if cmd.publish_type == PublishType.REQUEST:
            return self.config.request_route(cmd.route)
        if cmd.reply is None:
            self.config.configure_endpoint(
                EndpointOptions(address=address_of(cmd.route), pattern=cmd.pattern),
                role="publisher",
            )
        return self.config.route(cmd.route)

    async def build_message(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        route = self._route(cmd)
        validate_metadata(cmd.headers, cmd.correlation_id)
        codec = cmd.codec or self.codec
        body, _ = await codec.encode(cmd.body, self.config.fd_config._serializer)
        return ZMQRawMessage(
            frames=encode_frames(
                body,
                topic=message_topic(cmd.route),
                has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
            ),
            topic=message_topic(cmd.route),
            has_topic_frame=route.pattern == ZMQPattern.PUB_SUB,
        )

    async def _on_send(self, cmd: ZMQPublishCommand, raw: ZMQRawMessage) -> None:
        pass

    @override
    async def publish(self, cmd: ZMQPublishCommand) -> None:
        if cmd.reply is not None:
            reply = cmd.reply
            response = await self.build_message(cmd)
            if reply.socket is not None:
                await wait_for_socket(
                    reply.socket, reply.socket.send_multipart(response.frames)
                )
            reply.response = response
            if reply.pending is not None and not reply.pending.done():
                reply.pending.set_result(response)
            return
        route = self._route(cmd)
        if route.pattern == ZMQPattern.REQ_REP:
            msg = "Use request() for a req_rep route"
            raise FeatureNotSupportedException(msg)
        connection = self.config.connection
        raw = await self.build_message(cmd)
        socket = connection.socket(cmd.route, "publisher")
        await wait_for_socket(socket, socket.send_multipart(raw.frames))
        await self._on_send(cmd, raw)

    @override
    async def request(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        self._route(cmd).validate_request()
        connection = self.config.connection

        async def exchange() -> ZMQRawMessage:
            async with connection.request_limiter:
                connection._check_open()
                raw = await self.build_message(cmd)
                connection._check_open()
                route = self._route(cmd)
                route.validate_request()
                async with connection._request(route, raw.frames) as socket:
                    await self._on_send(cmd, raw)
                    while True:
                        try:
                            frames = await wait_for_socket(
                                socket, socket.recv_multipart()
                            )
                        except zmq.Again:
                            if int(socket.getsockopt(zmq.RCVTIMEO)) >= 0:
                                raise
                            await asyncio.sleep(0)
                            continue
                        return ZMQRawMessage(
                            frames=frames, topic=message_topic(cmd.route)
                        )

        return await asyncio.wait_for(exchange(), timeout=cmd.timeout)

    @override
    async def publish_batch(self, cmd: ZMQPublishCommand) -> None:
        msg = "ZeroMQ multipart is one message; batch publishing is not supported"
        raise FeatureNotSupportedException(msg)
