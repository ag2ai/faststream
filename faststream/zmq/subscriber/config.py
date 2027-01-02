from dataclasses import dataclass
from typing import Any

from faststream._internal.configs import (
    SubscriberSpecificationConfig,
    SubscriberUsecaseConfig,
)
from faststream.message import StreamMessage
from faststream.middlewares import AckPolicy
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.config import EndpointOptions
from faststream.zmq.message import ZMQRawMessage


@dataclass(kw_only=True)
class ZMQSubscriberConfig(
    SubscriberUsecaseConfig[ZMQRawMessage, StreamMessage[Any], ZMQBrokerConfig]
):
    endpoint: EndpointOptions

    @property
    def ack_policy(self) -> AckPolicy:
        return AckPolicy.MANUAL


@dataclass(kw_only=True)
class ZMQSubscriberSpecificationConfig(SubscriberSpecificationConfig):
    endpoint: EndpointOptions
