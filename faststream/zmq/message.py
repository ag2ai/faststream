from dataclasses import dataclass

import zmq.asyncio

from faststream.message import StreamMessage


@dataclass(kw_only=True, slots=True)
class ZMQRawMessage:
    frames: list[bytes]
    topic: str
    socket: zmq.asyncio.Socket | None = None
    has_topic_frame: bool = False


class ZMQMessage(StreamMessage[ZMQRawMessage]):
    pass
