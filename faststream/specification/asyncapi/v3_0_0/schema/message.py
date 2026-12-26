from faststream.specification.asyncapi.v2_6_0.schema.message import (
    CorrelationId,
    Message as BaseMessage,
)
from faststream.specification.asyncapi.v3_0_0.schema.bindings import MessageBinding

__all__ = ("CorrelationId", "Message")


class Message(BaseMessage):
    bindings: MessageBinding | None = None
