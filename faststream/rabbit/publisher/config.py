from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from faststream._internal.configs import (
    PublisherSpecificationConfig,
    PublisherUsecaseConfig,
)
from faststream._internal.constants import EMPTY
from faststream._internal.utils.path import Address
from faststream.rabbit.configs import RabbitBrokerConfig, RabbitConfig

if TYPE_CHECKING:
    from faststream.rabbit.connection import ConnectionSource
    from faststream.rabbit.schemas import Channel

    from .options import PublishKwargs


@dataclass(kw_only=True)
class RabbitPublisherSpecificationConfig(
    RabbitConfig,
    PublisherSpecificationConfig,
):
    routing_address: Address
    message_kwargs: "PublishKwargs"


@dataclass(kw_only=True)
class RabbitPublisherConfig(RabbitConfig, PublisherUsecaseConfig[RabbitBrokerConfig]):
    _outer_config: "RabbitBrokerConfig" = field(default_factory=RabbitBrokerConfig)
    connection: "ConnectionSource | None" = EMPTY
    channel: "Channel | None" = None

    routing_address: Address
    message_kwargs: "PublishKwargs"
