from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Generic

from faststream._internal.constants import EMPTY
from faststream._internal.types import MsgTypeWithFallback, StreamMsgType
from faststream.middlewares import AckPolicy

from .broker import BrokerConfigType_co

if TYPE_CHECKING:
    from faststream._internal.types import Decoder, Parser


@dataclass(kw_only=True)
class EndpointConfig(Generic[BrokerConfigType_co]):
    _outer_config: BrokerConfigType_co


@dataclass(kw_only=True)
class PublisherUsecaseConfig(
    EndpointConfig[BrokerConfigType_co],
    Generic[BrokerConfigType_co],
):
    pass


@dataclass(kw_only=True)
class SubscriberUsecaseConfig(
    EndpointConfig[BrokerConfigType_co],
    Generic[MsgTypeWithFallback, StreamMsgType, BrokerConfigType_co],
):
    no_reply: bool = False

    _ack_policy: AckPolicy = field(default_factory=lambda: EMPTY, repr=False)

    parser: "Parser[MsgTypeWithFallback, StreamMsgType]" = field(init=False)
    decoder: "Decoder[StreamMsgType]" = field(init=False)

    max_workers: int = 1

    @property
    def auto_ack_disabled(self) -> bool:
        return self.ack_policy is AckPolicy.MANUAL

    @property
    def ack_policy(self) -> AckPolicy:
        raise NotImplementedError
