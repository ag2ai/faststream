from collections.abc import Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from typing_extensions import TypedDict, Unpack

from faststream._internal.broker.router import BrokerRouter, SubscriberRoute
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.broker.registrator import (
    BoundRegistrator,
    PointRegistrator,
    PubSubRegistrator,
    SubscriberOptions,
)
from faststream.zmq.config import ZMQPattern
from faststream.zmq.message import ZMQRawMessage

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from fastapi.params import Depends as FastAPIDepends

    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.zmq.publisher.usecase import ZMQPublisher


class ZMQRoute(SubscriberRoute):
    def __init__(
        self,
        call: Callable[..., Any],
        *,
        topic: str | None = None,
        publishers: Iterable["ZMQPublisher"] = (),
        **options: Unpack[SubscriberOptions],
    ) -> None:
        for publisher in publishers:
            call = publisher(call)
        super().__init__(call, *((topic,) if topic is not None else ()), **options)


class PatternRouterOptions(TypedDict, total=False):
    subscriber_bind: bool | None
    publisher_bind: bool | None
    prefix: str
    dependencies: Sequence["Dependant | FastAPIDepends"]
    middlewares: Sequence["BrokerMiddleware[Any, Any]"]
    routers: Iterable["PatternRouter"]
    handlers: Iterable["ZMQRoute"]
    codec: "CodecProto | None"
    parser: "CustomCallable | None"
    decoder: "CustomCallable | None"
    include_in_schema: bool | None
    underlying_driver_annotations: "UnderlyingDriverAnnotations | None"


class _EndpointRouter(BoundRegistrator, BrokerRouter[ZMQRawMessage, ZMQBrokerConfig]):
    pattern: ClassVar[ZMQPattern]

    def __init__(self, endpoint: str, /, **options: Unpack[PatternRouterOptions]) -> None:
        self.endpoint = endpoint
        self._subscriber_bind = options.get("subscriber_bind")
        self._publisher_bind = options.get("publisher_bind")
        super().__init__(
            handlers=options.get("handlers", ()),
            routers=options.get("routers", ()),
            config=ZMQBrokerConfig(
                prefix=options.get("prefix", ""),
                broker_dependencies=cast(
                    "Sequence[Dependant]", options.get("dependencies", ())
                ),
                broker_middlewares=options.get("middlewares", ()),
                broker_codec=options.get("codec"),
                broker_parser=options.get("parser"),
                broker_decoder=options.get("decoder"),
                include_in_schema=options.get("include_in_schema"),
                underlying_driver_annotations=options.get("underlying_driver_annotations")
                or {},
            ),
        )


class PushPullRouter(PointRegistrator, _EndpointRouter):
    pattern = ZMQPattern.PUSH_PULL


class ReqRepRouter(PointRegistrator, _EndpointRouter):
    pattern = ZMQPattern.REQ_REP


class PubSubRouter(PubSubRegistrator, _EndpointRouter):
    pattern = ZMQPattern.PUB_SUB


PatternRouter = PushPullRouter | PubSubRouter | ReqRepRouter
