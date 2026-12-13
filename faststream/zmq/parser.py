from contextlib import suppress
from typing import TYPE_CHECKING, Any

from typing_extensions import override

from faststream._internal._compat import json_loads
from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import FeatureNotSupportedException
from faststream.zmq.message import ZMQMessage, ZMQRawMessage

if TYPE_CHECKING:
    from faststream._internal.types import CustomCallable, Parser
    from faststream.message import StreamMessage


def validate_metadata(
    headers: dict[str, Any] | None, correlation_id: str | None = None
) -> None:
    if headers:
        msg = "ZeroMQ does not support message headers"
        raise FeatureNotSupportedException(msg)
    if correlation_id:
        msg = "ZeroMQ does not support correlation_id metadata"
        raise FeatureNotSupportedException(msg)


def encode_frames(
    body: bytes, *, topic: str, has_topic_frame: bool = False
) -> list[bytes]:
    return [topic.encode(), body] if has_topic_frame else [body]


class ZMQParser:
    __slots__ = ()

    @staticmethod
    def response_parser(
        custom: "CustomCallable | None",
    ) -> "Parser[ZMQRawMessage, ZMQMessage]":
        if custom is None:
            return ZMQParser.parse_message
        parser = ParserComposition(custom, ZMQParser.parse_message)

        async def parse(raw: ZMQRawMessage) -> ZMQMessage:
            message = await parser(raw)
            message.correlation_id = ""
            return message

        return parse

    @staticmethod
    async def parse_message(raw: ZMQRawMessage) -> ZMQMessage:
        expected = 2 if raw.has_topic_frame else 1
        if len(raw.frames) != expected:
            msg = "Invalid ZeroMQ multipart frame count"
            raise ValueError(msg)
        message = ZMQMessage(raw_message=raw, body=raw.frames[-1])
        message.correlation_id = ""
        return message

    @staticmethod
    async def decode_message(message: "StreamMessage[Any]") -> Any:
        body: bytes = message.body
        with suppress(ValueError, UnicodeDecodeError):
            return json_loads(body)
        with suppress(UnicodeDecodeError):
            return body.decode()
        return body


class ZMQCodec(DefaultCodec):
    __slots__ = ()

    @override
    async def decode(self, msg: "StreamMessage[Any]") -> Any:
        return await ZMQParser.decode_message(msg)
