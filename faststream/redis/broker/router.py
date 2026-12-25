from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any, Optional, Union

from faststream._internal.broker.router import (
    ArgsContainer,
    BrokerRouter,
    SubscriberRoute,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy
from faststream.redis.configs.broker import RedisRouterConfig
from faststream.redis.message import UnifyRedisDict

from .registrator import RedisRegistrator

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        BrokerMiddleware,
        CustomCallable,
    )
    from faststream.redis.parser import MessageFormat
    from faststream.redis.schemas import ListSub, PubSub, StreamSub


class RedisPublisher(ArgsContainer):
    """Delayed RedisPublisher registration object.

    Just a copy of RedisRegistrator.publisher(...) arguments.
    """

    def __init__(
        self,
        channel: Union[str, "PubSub"] | None = None,
        *,
        list: Union[str, "ListSub"] | None = None,
        stream: Union[str, "StreamSub"] | None = None,
        headers: dict[str, Any] | None = None,
        reply_to: str = "",
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
        persistent: bool = True,
        message_format: type["MessageFormat"] | None = None,
    ) -> None:
        """Initialize the RedisPublisher.

        Args:
            channel:
                Redis PubSub object name to send message.
            list:
                Redis List object name to send message.
            stream:
                Redis Stream object name to send message.
            headers:
                Message headers to store metainformation. Can be overridden by `publish.headers` if specified.
            reply_to:
                Reply message destination PubSub object name.
            title:
                AsyncAPI publisher object title.
            description:
                AsyncAPI publisher object description.
            schema:
                AsyncAPI publishing message type.
            include_in_schema:
                Whetever to include operation in AsyncAPI schema or not.

            persistent: Whether to make the publisher persistent or not.
            message_format: Which format to use when parsing messages.
        """
        super().__init__(
            channel=channel,
            list=list,
            stream=stream,
            headers=headers,
            reply_to=reply_to,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
            persistent=persistent,
            message_format=message_format,
        )


class RedisRoute(SubscriberRoute):
    """Class to store delayed RedisBroker subscriber registration."""

    def __init__(
        self,
        call: Callable[..., "SendableMessage"]
        | Callable[..., Awaitable["SendableMessage"]],
        channel: Union[str, "PubSub"] | None = None,
        *,
        publishers: Iterable["RedisPublisher"] = (),
        list: Union[str, "ListSub"] | None = None,
        stream: Union[str, "StreamSub"] | None = None,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        title: str | None = None,
        description: str | None = None,
        reply_address_description: str | None = None,
        include_in_schema: bool = True,
        max_workers: int | None = None,
        persistent: bool = True,
        codec: Optional["CodecProto"] = None,
        message_format: type["MessageFormat"] | None = None,
    ) -> None:
        """Initialize the RedisRoute.

        Args:
            call:
                Message handler function to wrap the same with `@broker.subscriber(...)` way.
            channel:
                Redis PubSub object name to send message.
            publishers:
                Redis publishers to broadcast the handler result.
            list:
                Redis List object name to send message.
            stream:
                Redis Stream object name to send message.
            dependencies:
                Dependencies list (`[Dependant(),]`) to apply to the subscriber.
            parser:
                Parser to map original **aio_pika.IncomingMessage** Msg to FastStream one.
            decoder:
                Function to decode FastStream msg bytes body to python objects.
            ack_policy:
                Acknowledgement policy of the handler.
            no_reply:
                Whether to disable **FastStream** RPC and Reply To auto responses or not.
            title:
                AsyncAPI subscriber object title.
            description:
                AsyncAPI subscriber object description. Uses decorated docstring as default.
            reply_address_description:
                Description of the reply address in AsyncAPI 3.
            include_in_schema:
                Whetever to include operation in AsyncAPI schema or not.
            max_workers:
                Number of workers to process messages concurrently.
            persistent: Whether to make the subscriber persistent or not.
            codec: Custom codec object.
            message_format: Which format to use when parsing messages.
        """
        super().__init__(
            call,
            channel=channel,
            publishers=publishers,
            list=list,
            stream=stream,
            dependencies=dependencies,
            max_workers=max_workers,
            parser=parser,
            decoder=decoder,
            ack_policy=ack_policy,
            no_reply=no_reply,
            title=title,
            description=description,
            reply_address_description=reply_address_description,
            include_in_schema=include_in_schema,
            persistent=persistent,
            codec=codec,
            message_format=message_format,
        )


class RedisRouter(
    RedisRegistrator,
    BrokerRouter[UnifyRedisDict, RedisRouterConfig],
):
    """Includable to RedisBroker router."""

    def __init__(
        self,
        prefix: str = "",
        handlers: Iterable[RedisRoute] = (),
        *,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[RedisRegistrator] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        include_in_schema: bool | None = None,
        ack_policy: "AckPolicy" = EMPTY,
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        """Initialize the RedisRouter.

        Args:
            prefix:
                String prefix to add to all subscribers queues.
            handlers:
                Route object to include.
            dependencies:
                Dependencies list (`[Dependant(),]`) to apply to all routers' publishers/subscribers.
            middlewares:
                Router middlewares to apply to all routers' publishers/subscribers.
            routers:
                Routers to apply to broker.
            parser:
                Parser to map original **IncomingMessage** Msg to FastStream one.
            decoder:
                Function to decode FastStream msg bytes body to python objects.
            include_in_schema:
                Whetever to include operation in AsyncAPI schema or not.
            ack_policy:
                Default acknowledgement policy for all subscribers in this router.
                Can be overridden at the subscriber level.
            underlying_driver_annotations: Extra driver type hints that
                FastStream cannot inject, mapped to the annotation to use
                instead. Merged over the broker's own rows. Wrap a value in
                `UnderlyingDriverAnnotation` to name the import to suggest.
        """
        super().__init__(
            handlers=handlers,
            config=RedisRouterConfig(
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
