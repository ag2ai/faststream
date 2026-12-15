from dataclasses import dataclass

from faststream._internal.configs import (
    SubscriberSpecificationConfig,
    SubscriberUsecaseConfig,
)
from faststream.middlewares import AckPolicy
from faststream.zmq.config import EndpointOptions


@dataclass(kw_only=True)
class ZMQSubscriberConfig(SubscriberUsecaseConfig):
    endpoint: EndpointOptions

    @property
    def ack_policy(self) -> AckPolicy:
        return AckPolicy.MANUAL


@dataclass(kw_only=True)
class ZMQSubscriberSpecificationConfig(SubscriberSpecificationConfig):
    endpoint: EndpointOptions
