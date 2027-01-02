from typing import TYPE_CHECKING

from faststream._internal.endpoint.subscriber.call_item import CallsCollection
from faststream.exceptions import SetupError
from faststream.zmq.config import EndpointOptions, ZMQPattern
from faststream.zmq.message import ZMQRawMessage

from .config import ZMQSubscriberConfig, ZMQSubscriberSpecificationConfig
from .specification import ZMQSubscriberSpecification
from .usecases import (
    PubSubSubscriber,
    PushPullSubscriber,
    ReqRepSubscriber,
    ZMQSubscriber,
)

if TYPE_CHECKING:
    from faststream.zmq.broker.config import ZMQBrokerConfig


def create_subscriber(
    *,
    options: EndpointOptions,
    broker_config: "ZMQBrokerConfig",
    no_reply: bool,
    max_workers: int,
    title: str | None,
    description: str | None,
    include_in_schema: bool,
) -> ZMQSubscriber:
    if options.pattern == ZMQPattern.REQ_REP and max_workers != 1:
        msg = "REP sockets require max_workers=1"
        raise SetupError(msg)
    calls = CallsCollection[ZMQRawMessage]()
    config = ZMQSubscriberConfig(
        endpoint=options,
        no_reply=no_reply,
        max_workers=max_workers,
        _outer_config=broker_config,
    )
    spec = ZMQSubscriberSpecification(
        broker_config,
        ZMQSubscriberSpecificationConfig(
            endpoint=options,
            title_=title,
            description_=description,
            include_in_schema=include_in_schema,
        ),
        calls,
    )
    if options.pattern == ZMQPattern.PUB_SUB:
        return PubSubSubscriber(config, spec, calls)
    if options.pattern == ZMQPattern.REQ_REP:
        return ReqRepSubscriber(config, spec, calls)
    return PushPullSubscriber(config, spec, calls)
