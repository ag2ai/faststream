from typing import Annotated

import zmq.asyncio

from faststream._internal.fastapi.context import Context, ContextRepo, Logger
from faststream.zmq.broker.broker import ZMQBroker as ZMQBrokerDriver
from faststream.zmq.message import ZMQMessage as ZMQMessageDriver
from faststream.zmq.runtime import ZMQConnection

from .fastapi import ZMQRouter

__all__ = (
    "Client",
    "Context",
    "ContextRepo",
    "Logger",
    "Socket",
    "ZMQBroker",
    "ZMQContext",
    "ZMQMessage",
    "ZMQRouter",
)

Client = Annotated[ZMQConnection, Context("broker._connection")]
ZMQContext = Annotated[zmq.asyncio.Context, Context("broker._connection.context")]
Socket = Annotated[zmq.asyncio.Socket, Context("message.raw_message.socket")]
ZMQBroker = Annotated[ZMQBrokerDriver, Context("broker")]
ZMQMessage = Annotated[ZMQMessageDriver, Context("message")]
