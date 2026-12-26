from typing import Any

from pydantic import BaseModel
from typing_extensions import Self

from faststream.specification.asyncapi.v2_6_0.schema.bindings.mqtt import (
    ChannelBinding,
    OperationBinding,
)
from faststream.specification.schema.bindings import mqtt

__all__ = (
    "ChannelBinding",
    "MessageBinding",
    "OperationBinding",
)


class MessageBinding(BaseModel):
    """MQTT 5.0 PUBLISH properties for an AsyncAPI message."""

    payloadFormatIndicator: int | None = None
    correlationData: dict[str, Any] | None = None
    contentType: str | None = None
    responseTopic: str | dict[str, Any] | None = None
    bindingVersion: str = "0.2.0"

    @classmethod
    def from_sub(cls, binding: mqtt.MessageBinding) -> Self:
        return cls(
            payloadFormatIndicator=binding.payloadFormatIndicator,
            correlationData=binding.correlationData,
            contentType=binding.contentType,
            responseTopic=binding.responseTopic,
            bindingVersion=binding.bindingVersion,
        )
