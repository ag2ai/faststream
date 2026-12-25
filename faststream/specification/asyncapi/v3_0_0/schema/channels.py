from pydantic import BaseModel
from typing_extensions import Self

from faststream._internal._compat import PYDANTIC_V2
from faststream.specification.asyncapi.v3_0_0.schema.bindings import (
    ChannelBinding,
    MessageBinding,
)
from faststream.specification.asyncapi.v3_0_0.schema.message import Message
from faststream.specification.schema import PublisherSpec, SubscriberSpec

from .utils import Reference


class Channel(BaseModel):
    """A class to represent a channel.

    Attributes:
        address: A string representation of this channel's address, absent
            where there is none to give.
        description : optional description of the channel
        servers : optional list of servers associated with the channel
        bindings : optional channel binding
        parameters : optional parameters associated with the channel

    Configurations:
        model_config : configuration for the model (only applicable for Pydantic version 2)
        Config : configuration for the class (only applicable for Pydantic version 1)
    """

    address: str | None = None
    description: str | None = None
    servers: list[dict[str, str]] | None = None
    messages: dict[str, Message | Reference]
    bindings: ChannelBinding | None = None

    # TODO:
    # parameters: Optional[Parameter] = None

    if PYDANTIC_V2:
        model_config = {"extra": "allow"}

    else:

        class Config:
            extra = "allow"

    @classmethod
    def from_sub(
        cls,
        subscriber: SubscriberSpec,
        servers: list[dict[str, str]] | None = None,
        *,
        request_bindings: MessageBinding | None = None,
    ) -> Self:
        message = subscriber.operation.message
        assert message.title

        *left, right = message.title.split(":")
        message.title = ":".join((*left, f"Subscribe{right}"))
        request = Message.from_spec(message)
        request.bindings = request_bindings

        return cls(
            description=subscriber.description,
            address=subscriber.address,
            messages={"SubscribeMessage": request},
            bindings=ChannelBinding.from_sub(subscriber.bindings),
            servers=servers,
        )

    @classmethod
    def from_pub(
        cls,
        publisher: PublisherSpec,
        servers: list[dict[str, str]] | None = None,
    ) -> Self:
        return cls(
            description=publisher.description,
            address=publisher.address,
            messages={
                "Message": Message.from_spec(publisher.operation.message),
            },
            bindings=ChannelBinding.from_pub(publisher.bindings),
            servers=servers,
        )
