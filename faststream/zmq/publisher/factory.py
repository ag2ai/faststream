from typing import TYPE_CHECKING, Any

from faststream.zmq.config import EndpointOptions

from .config import ZMQPublisherConfig, ZMQPublisherSpecificationConfig
from .specification import ZMQPublisherSpecification
from .usecase import ZMQPublisher

if TYPE_CHECKING:
    from faststream.zmq.broker.config import ZMQBrokerConfig


def create_publisher(
    *,
    options: EndpointOptions,
    broker_config: "ZMQBrokerConfig",
    headers: dict[str, str] | None,
    schema: Any,
    title: str | None,
    description: str | None,
    include_in_schema: bool,
) -> ZMQPublisher:
    config = ZMQPublisherConfig(
        endpoint=options,
        headers=headers,
        _outer_config=broker_config,
    )
    spec = ZMQPublisherSpecification(
        broker_config,
        ZMQPublisherSpecificationConfig(
            endpoint=options,
            title_=title,
            description_=description,
            schema_=schema,
            include_in_schema=include_in_schema,
        ),
    )
    return ZMQPublisher(config, spec)
