from abc import abstractmethod
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from typing_extensions import TypedDict, Unpack, override

from faststream._internal.broker.registrator import Registrator
from faststream.exceptions import SetupError
from faststream.zmq.broker.config import EndpointConfig, ZMQBrokerConfig
from faststream.zmq.config import EndpointOptions, ZMQPattern
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.publisher.factory import create_publisher
from faststream.zmq.publisher.usecase import ZMQPublisher
from faststream.zmq.subscriber.factory import create_subscriber
from faststream.zmq.subscriber.usecases import ZMQSubscriber

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from fastapi.params import Depends as FastAPIDepends

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable


class SubscriberOptions(TypedDict, total=False):
    no_reply: bool
    max_workers: int
    dependencies: Sequence["Dependant | FastAPIDepends"]
    parser: "CustomCallable | None"
    decoder: "CustomCallable | None"
    codec: "CodecProto | None"
    persistent: bool
    title: str | None
    description: str | None
    include_in_schema: bool


class PublisherOptions(TypedDict, total=False):
    headers: dict[str, str] | None
    persistent: bool
    title: str | None
    description: str | None
    schema: Any
    include_in_schema: bool


class _Registrator(Registrator[ZMQRawMessage, ZMQBrokerConfig]):
    @abstractmethod
    def subscriber(self, *args: Any, **kwargs: Any) -> ZMQSubscriber: ...

    @abstractmethod
    def publisher(self, *args: Any, **kwargs: Any) -> ZMQPublisher: ...

    @override
    def include_router(
        self,
        router: Registrator[ZMQRawMessage, Any],
        *,
        prefix: str = "",
        dependencies: Sequence["Dependant | FastAPIDepends"] = (),
        middlewares: Sequence["BrokerMiddleware[ZMQRawMessage]"] = (),
        include_in_schema: bool | None = None,
    ) -> None:
        if not isinstance(router, _Registrator):
            msg = f"Expected a ZeroMQ router, got {type(router).__name__}"
            raise SetupError(msg)
        if router.parent is self:
            return
        if any(
            sub.running or sub._socket is not None
            for sub in cast("list[ZMQSubscriber]", router.subscribers)
        ):
            msg = "Stop active ZeroMQ subscribers before moving their router"
            raise SetupError(msg)
        if self.config._connection is not None and isinstance(router, BoundRegistrator):
            config = self.config.broker_config
            with config.registering_routes():
                router.prepare(config)
                for subscriber in cast("list[ZMQSubscriber]", router.subscribers):
                    config.configure_endpoint(subscriber._endpoint, role="subscriber")
                for publisher in cast("list[ZMQPublisher]", router.publishers):
                    config.configure_endpoint(publisher._endpoint, role="publisher")
        super().include_router(
            router,
            prefix=prefix,
            dependencies=cast("Sequence[Dependant]", dependencies),
            middlewares=middlewares,
            include_in_schema=include_in_schema,
        )

    def _create_subscriber(
        self,
        options: EndpointOptions,
        *,
        no_reply: bool = False,
        max_workers: int = 1,
        dependencies: Sequence["Dependant | FastAPIDepends"] = (),
        parser: "CustomCallable | None" = None,
        decoder: "CustomCallable | None" = None,
        codec: "CodecProto | None" = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> ZMQSubscriber:
        subscriber = create_subscriber(
            options=options,
            broker_config=cast(
                "ZMQBrokerConfig",
                EndpointConfig(
                    self.config, local_decoding=codec is not None or decoder is not None
                ),
            ),
            title=title,
            description=description,
            include_in_schema=include_in_schema,
            no_reply=no_reply,
            max_workers=max_workers,
        )
        self._register_subscriber(subscriber, persistent=persistent)
        return subscriber.add_call(
            parser_=parser,
            decoder_=decoder,
            codec_=codec,
            dependencies_=cast("Sequence[Dependant]", dependencies),
        )

    def _create_publisher(
        self,
        options: EndpointOptions,
        *,
        headers: dict[str, str] | None = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        schema: Any = None,
        include_in_schema: bool = True,
    ) -> ZMQPublisher:
        publisher = create_publisher(
            options=options,
            broker_config=cast("ZMQBrokerConfig", EndpointConfig(self.config)),
            title=title,
            description=description,
            include_in_schema=include_in_schema,
            headers=headers,
            schema=schema,
        )
        self._register_publisher(publisher, persistent=persistent)
        return publisher


class ZMQRegistrator(_Registrator):
    def subscriber(
        self,
        endpoint: str,
        *,
        bind: bool | None = None,
        **options: Unpack[SubscriberOptions],
    ) -> ZMQSubscriber:
        return self._create_subscriber(
            EndpointOptions(address=endpoint, bind=bind), **options
        )

    def publisher(
        self,
        endpoint: str,
        *,
        bind: bool | None = None,
        **options: Unpack[PublisherOptions],
    ) -> ZMQPublisher:
        return self._create_publisher(
            EndpointOptions(address=endpoint, bind=bind), **options
        )


class BoundRegistrator(_Registrator):
    endpoint: str
    pattern: ClassVar[ZMQPattern]
    _subscriber_bind: bool | None
    _publisher_bind: bool | None

    def prepare(self, config: ZMQBrokerConfig) -> None:
        endpoint = config.route(self.endpoint).endpoint
        config.set_bind_default(endpoint, "subscriber", self._subscriber_bind)
        config.set_bind_default(endpoint, "publisher", self._publisher_bind)
        config.configure_endpoint(
            EndpointOptions(address=self.endpoint, pattern=self.pattern),
            role="router",
        )
        for router in self.routers:
            if isinstance(router, BoundRegistrator):
                router.prepare(config)

    def _bound_subscriber(
        self, topic: str | None, bind: bool | None, options: SubscriberOptions
    ) -> ZMQSubscriber:
        return self._create_subscriber(
            EndpointOptions(
                address=self.endpoint,
                topic=topic,
                pattern=self.pattern,
                bind=bind if bind is not None else self._subscriber_bind,
            ),
            **options,
        )

    def _bound_publisher(
        self, topic: str | None, bind: bool | None, options: PublisherOptions
    ) -> ZMQPublisher:
        return self._create_publisher(
            EndpointOptions(
                address=self.endpoint,
                topic=topic,
                pattern=self.pattern,
                bind=bind if bind is not None else self._publisher_bind,
            ),
            **options,
        )


class PointRegistrator(BoundRegistrator):
    def subscriber(
        self, *, bind: bool | None = None, **options: Unpack[SubscriberOptions]
    ) -> ZMQSubscriber:
        return self._bound_subscriber(None, bind, options)

    def publisher(
        self, *, bind: bool | None = None, **options: Unpack[PublisherOptions]
    ) -> ZMQPublisher:
        return self._bound_publisher(None, bind, options)


class PubSubRegistrator(BoundRegistrator):
    def subscriber(
        self,
        topic: str = "",
        *,
        bind: bool | None = None,
        **options: Unpack[SubscriberOptions],
    ) -> ZMQSubscriber:
        return self._bound_subscriber(topic, bind, options)

    def publisher(
        self,
        topic: str = "",
        *,
        bind: bool | None = None,
        **options: Unpack[PublisherOptions],
    ) -> ZMQPublisher:
        return self._bound_publisher(topic, bind, options)
