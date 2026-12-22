from contextlib import suppress
from typing import TYPE_CHECKING, Any

from typing_extensions import override

from faststream._internal._compat import json_loads
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import FeatureNotSupportedException
from faststream.zmq.message import ZMQMessage, ZMQRawMessage

if TYPE_CHECKING:
    from faststream._internal.types import Parser, StreamMsgType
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


def with_zmq_metadata(
    parser: "Parser[ZMQRawMessage, StreamMsgType]",
) -> "Parser[ZMQRawMessage, StreamMsgType]":
    async def parse(raw: ZMQRawMessage) -> "StreamMsgType":
        message = await parser(raw)
        if raw.reply is not None:
            message.reply_to = raw.topic
        message.correlation_id = ""
        return message

    return parse


class ZMQParser:
    __slots__ = ()

    @staticmethod
    async def parse_message(raw: ZMQRawMessage) -> ZMQMessage:
        expected = 2 if raw.has_topic_frame else 1
        if len(raw.frames) != expected:
            msg = "Invalid ZeroMQ multipart frame count"
            raise ValueError(msg)
        message = ZMQMessage(
            raw_message=raw,
            body=raw.frames[-1],
            reply_to=raw.topic if raw.reply is not None else "",
        )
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
