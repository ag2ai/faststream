from typing import Annotated

import zmq.asyncio

from faststream._internal.context import Context as ContextField
from faststream.annotations import ContextRepo, Logger
from faststream.params import NoCast
from faststream.zmq.broker.broker import ZMQBroker as ZMQBrokerDriver
from faststream.zmq.message import ZMQMessage as ZMQMessageDriver
from faststream.zmq.runtime import ZMQConnection

__all__ = (
    "Client",
    "Context",
    "ContextRepo",
    "Logger",
    "NoCast",
    "Socket",
    "ZMQBroker",
    "ZMQMessage",
)

Client = Annotated[ZMQConnection, ContextField("broker._connection")]
Context = Annotated[zmq.asyncio.Context, ContextField("broker._connection.context")]
Socket = Annotated[zmq.asyncio.Socket, ContextField("message.raw_message.socket")]
ZMQMessage = Annotated[ZMQMessageDriver, ContextField("message")]
ZMQBroker = Annotated[ZMQBrokerDriver, ContextField("broker")]
