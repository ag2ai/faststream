from abc import abstractmethod
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from typing_extensions import TypedDict, Unpack

from faststream._internal.broker.registrator import Registrator
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.config import EndpointOptions, ZMQPattern
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.publisher.factory import create_publisher
from faststream.zmq.publisher.usecase import ZMQPublisher
from faststream.zmq.subscriber.factory import create_subscriber
from faststream.zmq.subscriber.usecase import ZMQSubscriber

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import CustomCallable


class SubscriberOptions(TypedDict, total=False):
    no_reply: bool
    max_workers: int
    dependencies: Sequence["Dependant"]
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

    def _create_subscriber(
        self,
        options: EndpointOptions,
        *,
        no_reply: bool = False,
        max_workers: int = 1,
        dependencies: Sequence["Dependant"] = (),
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
            broker_config=cast("ZMQBrokerConfig", self.config),
            title=title,
            description=description,
            include_in_schema=include_in_schema,
            no_reply=no_reply,
            max_workers=max_workers,
        )
        super().subscriber(subscriber, persistent=persistent)
        return subscriber.add_call(
            parser_=parser, decoder_=decoder, codec_=codec, dependencies_=dependencies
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
            broker_config=cast("ZMQBrokerConfig", self.config),
            title=title,
            description=description,
            include_in_schema=include_in_schema,
            headers=headers,
            schema=schema,
        )
        super().publisher(publisher, persistent=persistent)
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
