from pydantic import BaseModel
from typing_extensions import Self

from faststream._internal._compat import PYDANTIC_V2
from faststream.specification.asyncapi.v3_0_0.schema.bindings import (
    mqtt as mqtt_bindings,
)
from faststream.specification.schema.bindings import MessageBinding as SpecBinding


class MessageBinding(BaseModel):
    mqtt: mqtt_bindings.MessageBinding | None = None

    if PYDANTIC_V2:
        model_config = {"extra": "allow"}

    else:

        class Config:
            extra = "allow"

    @classmethod
    def from_sub(cls, binding: SpecBinding | None) -> Self | None:
        if binding is None or binding.mqtt is None:
            return None

        return cls(mqtt=mqtt_bindings.MessageBinding.from_sub(binding.mqtt))
