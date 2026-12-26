from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any, Optional

from zmqtt import Message, QoS

from faststream._internal.broker.router import (
    ArgsContainer,
    BrokerRouter,
    SubscriberRoute,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy
from faststream.mqtt.broker.config import MQTTBrokerConfig

from .registrator import MQTTRegistrator

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable


class MQTTPublisher(ArgsContainer):
    """Delayed MQTTPublisher registration object.

    A copy of MQTTRegistrator.publisher(...) arguments for use in MQTTRoute.
    """

    def __init__(
        self,
        topic: str,
        *,
        qos: QoS = QoS.AT_MOST_ONCE,
        retain: bool = False,
        headers: dict[str, str] | None = None,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> None:
        super().__init__(
            topic,
            qos=qos,
            retain=retain,
            headers=headers,
            persistent=persistent,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )


class MQTTRoute(SubscriberRoute):
    """Class to store delayed MQTTBroker subscriber registration."""

    def __init__(
        self,
        call: Callable[..., "SendableMessage"]
        | Callable[..., Awaitable["SendableMessage"]],
        topic: str,
        *,
        publishers: Iterable["MQTTPublisher"] = (),
        qos: QoS = QoS.AT_MOST_ONCE,
        shared: str | None = None,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        reply_address_description: str | None = None,
        include_in_schema: bool = True,
        codec: Optional["CodecProto"] = None,
    ) -> None:
        super().__init__(
            call,
            topic,
            publishers=publishers,
            persistent=persistent,
            qos=qos,
            shared=shared,
            ack_policy=ack_policy,
            no_reply=no_reply,
            dependencies=dependencies,
            parser=parser,
            decoder=decoder,
            max_workers=max_workers,
            title=title,
            description=description,
            reply_address_description=reply_address_description,
            include_in_schema=include_in_schema,
            codec=codec,
        )


class MQTTRouter(
    MQTTRegistrator,
    BrokerRouter[Message, MQTTBrokerConfig],
):
    """Includable to MQTTBroker router."""

    def __init__(
        self,
        prefix: str = "",
        handlers: Iterable[MQTTRoute] = (),
        *,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[MQTTRegistrator] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        include_in_schema: bool | None = None,
        ack_policy: AckPolicy = EMPTY,
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        super().__init__(
            handlers=handlers,
            config=MQTTBrokerConfig(
                prefix=prefix,
                ack_policy=ack_policy,
                broker_dependencies=dependencies,
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                include_in_schema=include_in_schema,
                underlying_driver_annotations=underlying_driver_annotations or {},
            ),
            routers=routers,
        )
