import asyncio
from dataclasses import dataclass

import zmq.asyncio

from faststream.message import StreamMessage


@dataclass(kw_only=True, slots=True)
class ZMQRawMessage:
    frames: list[bytes]
    topic: str
    socket: zmq.asyncio.Socket | None = None
    has_topic_frame: bool = False
    subscription: str | None = None
    reply: "ZMQReply | None" = None


@dataclass(kw_only=True, slots=True)
class ZMQReply:
    socket: zmq.asyncio.Socket | None = None
    response: ZMQRawMessage | None = None
    pending: asyncio.Future[ZMQRawMessage] | None = None


class ZMQMessage(StreamMessage[ZMQRawMessage]):
    pass
