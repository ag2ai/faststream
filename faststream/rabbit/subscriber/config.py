from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional

from faststream._internal.configs import (
    SubscriberSpecificationConfig,
    SubscriberUsecaseConfig,
)
from faststream._internal.constants import EMPTY
from faststream.message import StreamMessage
from faststream.middlewares import AckPolicy
from faststream.rabbit.configs import RabbitBrokerConfig, RabbitConfig
from faststream.rabbit.configs.broker import validate_subscriber_connection

if TYPE_CHECKING:
    from faststream.rabbit.connection import Connection, ConnectionPool
    from faststream.rabbit.schemas import Channel


@dataclass(kw_only=True)
class RabbitSubscriberSpecificationConfig(
    RabbitConfig,
    SubscriberSpecificationConfig,
):
    pass


@dataclass(kw_only=True)
class RabbitSubscriberConfig(
    RabbitConfig, SubscriberUsecaseConfig[Any, StreamMessage[Any], RabbitBrokerConfig]
):
    _outer_config: "RabbitBrokerConfig" = field(default_factory=RabbitBrokerConfig)
    connection: "Connection | ConnectionPool | None" = EMPTY

    consume_args: dict[str, Any] | None = None
    channel: Optional["Channel"] = None

    def __post_init__(self) -> None:
        validate_subscriber_connection(self.connection)

    @property
    def ack_first(self) -> bool:
        return self.ack_policy is AckPolicy.ACK_FIRST

    @property
    def auto_ack_disabled(self) -> bool:
        return self.ack_policy in {AckPolicy.MANUAL, AckPolicy.ACK_FIRST}

    @property
    def ack_policy(self) -> AckPolicy:
        if self._ack_policy is EMPTY:
            if self._outer_config.ack_policy is not EMPTY:
                return self._outer_config.ack_policy
            return AckPolicy.REJECT_ON_ERROR

        return self._ack_policy
