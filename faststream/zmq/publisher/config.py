from dataclasses import dataclass

from faststream._internal.configs import (
    PublisherSpecificationConfig,
    PublisherUsecaseConfig,
)
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.config import EndpointOptions


@dataclass(kw_only=True)
class ZMQPublisherConfig(PublisherUsecaseConfig[ZMQBrokerConfig]):
    endpoint: EndpointOptions
    headers: dict[str, str] | None = None


@dataclass(kw_only=True)
class ZMQPublisherSpecificationConfig(PublisherSpecificationConfig):
    endpoint: EndpointOptions
