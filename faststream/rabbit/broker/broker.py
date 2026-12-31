import asyncio
import logging
from collections.abc import Iterable, Sequence
from contextlib import AsyncExitStack
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Optional,
    Union,
    overload,
)
from urllib.parse import urlparse

import anyio
from aio_pika import IncomingMessage, RobustConnection
from aio_pika.abc import AbstractRobustConnection
from aio_pika.exceptions import AMQPConnectionError
from aio_pika.pool import Pool
from fast_depends import Provider, dependency_provider
from typing_extensions import TypeVar, override
from yarl import URL

from faststream.__about__ import SERVICE_NAME
from faststream._internal.broker import BrokerUsecase
from faststream._internal.constants import EMPTY
from faststream._internal.context.repository import ContextRepo
from faststream._internal.di import FastDependsConfig
from faststream._internal.types import IdGenerator
from faststream.exceptions import SetupError
from faststream.message import gen_cor_id
from faststream.middlewares import AckPolicy
from faststream.rabbit.address import publish_routing_key
from faststream.rabbit.configs import RabbitBrokerConfig
from faststream.rabbit.connection import ConnectionPool
from faststream.rabbit.helpers.channel_manager import ChannelManagerImpl
from faststream.rabbit.helpers.connection_manager import ConnectionManager
from faststream.rabbit.helpers.declarer import RabbitDeclarerImpl
from faststream.rabbit.helpers.operation_tracker import OperationTracker
from faststream.rabbit.publisher.producer import (
    AioPikaFastProducerImpl,
)
from faststream.rabbit.response import RabbitPublishCommand
from faststream.rabbit.schemas import (
    RABBIT_REPLY,
    Channel,
    RabbitExchange,
    RabbitQueue,
)
from faststream.rabbit.security import parse_security
from faststream.rabbit.subscriber import RabbitSubscriber
from faststream.rabbit.utils import build_url, update_connection_url
from faststream.response.publish_type import PublishType
from faststream.specification.schema import BrokerSpec

from .logging import make_rabbit_logger_state
from .registrator import RabbitRegistrator

if TYPE_CHECKING:
    from types import TracebackType

    import aiormq
    from aio_pika import (
        RobustChannel,
        RobustExchange,
        RobustQueue,
    )
    from aio_pika.abc import (
        AbstractConnection,
        CallbackType,
        DateType,
        HeadersType,
        SSLOptions,
        TimeoutType,
    )
    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import LoggerProto
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        BrokerMiddleware,
        CustomCallable,
    )
    from faststream.rabbit.connection import Connection, ConnectionSource
    from faststream.rabbit.helpers import RabbitDeclarer
    from faststream.rabbit.message import RabbitMessage
    from faststream.rabbit.types import AioPikaSendableMessage
    from faststream.rabbit.utils import RabbitClientProperties
    from faststream.security import BaseSecurity
    from faststream.specification.schema.extra import Tag, TagDict


_PoolT = TypeVar("_PoolT", bound=ConnectionPool | None, default=None)
_BrokerConnection = RobustConnection | Pool[AbstractRobustConnection]


class RabbitBroker(
    RabbitRegistrator,
    BrokerUsecase[IncomingMessage, _BrokerConnection, RabbitBrokerConfig],
    Generic[_PoolT],
):
    """A class to represent a RabbitMQ broker."""

    def __init__(
        self,
        url: Union[str, "URL", None] = "amqp://guest:guest@localhost:5672/",
        *,
        host: str | None = None,
        port: int | None = None,
        virtualhost: str | None = None,
        ssl_options: Optional["SSLOptions"] = None,
        client_properties: Optional["RabbitClientProperties"] = None,
        timeout: "TimeoutType" = None,
        fail_fast: bool = EMPTY,
        reconnect_interval: "TimeoutType" = None,
        on_close: Sequence[
            "CallbackType[AbstractConnection, [BaseException | None], None]"
        ]
        | None = None,
        on_reconnected: Sequence["CallbackType[AbstractRobustConnection, [], None]"]
        | None = None,
        default_channel: Optional["Channel"] = None,
        connection: _PoolT = None,  # type: ignore[assignment]
        publisher_connection: Optional["ConnectionSource"] = None,
        subscriber_connection: "Connection | ConnectionPool | None" = None,
        app_id: str | None = SERVICE_NAME,
        # broker base args
        graceful_timeout: float | None = 15.0,
        ack_policy: AckPolicy = EMPTY,
        id_generator: IdGenerator = gen_cor_id,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        parser: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[RabbitRegistrator] = (),
        # AsyncAPI args
        security: Optional["BaseSecurity"] = None,
        specification_url: str | None = None,
        protocol: str | None = None,
        protocol_version: str | None = "0.9.1",
        description: str | None = None,
        tags: Iterable[Union["Tag", "TagDict"]] = (),
        # logging args
        logger: Optional["LoggerProto"] = EMPTY,
        log_level: int = logging.INFO,
        # FastDepends args
        apply_types: bool = True,
        serializer: Optional["SerializerProto"] = EMPTY,
        provider: Optional["Provider"] = None,
        context: Optional["ContextRepo"] = None,
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        """Initialize the RabbitBroker.

        Args:
            url: RabbitMQ destination location to connect.
            host: Destination host. This option overrides `url` option host.
            port: Destination port. This option overrides `url` option port.
            virtualhost: RabbitMQ virtual host to use in the current broker connection.
            ssl_options: Extra ssl options to establish connection.
            client_properties: Add custom client capability.
            timeout: Connection establishment timeout.
            fail_fast: Broker startup raises `AMQPConnectionError` if RabbitMQ is unreachable.
            reconnect_interval: Time to sleep between reconnection attempts.
            on_close: Callbacks receiving the connection and closing exception when the connection closes, including during shutdown. Supports sync and async functions. Execution order is not guaranteed.
            on_reconnected: Callbacks receiving the connection after reconnection. Supports sync and async functions. Execution order is not guaranteed.
            default_channel: Default channel settings to use.
            connection: Broker-wide pool used instead of a primary connection.
            publisher_connection: Default connection or pool for outgoing messages.
            subscriber_connection: Shared connection or round-robin pool for subscribers.
            app_id: Application name to mark outgoing messages by.
            graceful_timeout: Graceful shutdown timeout. Broker waits for all running subscribers completion before shut down.
            ack_policy: Default acknowledgement policy for all subscribers. Individual subscribers can override.
            id_generator: Factory used to generate `correlation_id` when a publish/request call doesn't set one explicitly.
                Defaults to `gen_cor_id` (uuid4-based).
            decoder: Custom decoder object.
            codec: Custom codec object.
            parser: Custom parser object.
            dependencies: Dependencies to apply to all broker subscribers.
            middlewares: Middlewares to apply to all broker publishers/subscribers.
            routers: RabbitRouters to build a broker with.
            security: Security options to connect broker and generate AsyncAPI server security information.
                Use RabbitExternalAuth for RabbitMQ SASL EXTERNAL.
            specification_url: AsyncAPI hardcoded server addresses. Use `servers` if not specified.
            protocol: AsyncAPI server protocol.
            protocol_version: AsyncAPI server protocol version.
            description: AsyncAPI server description.
            tags: AsyncAPI server tags.
            logger: User-specified logger to pass into Context and log service messages.
            log_level: Service messages log level.
            apply_types: Whether to use FastDepends or not.
            serializer: FastDepends-compatible serializer to validate incoming messages.
            provider: Provider for FastDepends.
            context: Context for FastDepends.
            underlying_driver_annotations: Extra driver type hints that
                FastStream cannot inject, mapped to the annotation to use
                instead. Merged over the broker's own rows. Wrap a value in
                `UnderlyingDriverAnnotation` to name the import to suggest.
        """
        security_args = parse_security(security)

        amqp_url = build_url(
            url,
            host=host,
            port=port,
            virtualhost=virtualhost,
            ssl_options=ssl_options,
            client_properties=client_properties,
            login=security_args.get("login"),
            password=security_args.get("password"),
            ssl=security_args.get("ssl"),
            auth=security_args.get("auth"),
        )

        if specification_url is None:
            specification_url = str(amqp_url.with_user(None))

        # respect ascynapi_url argument scheme
        built_asyncapi_url = urlparse(specification_url)
        if protocol is None:
            protocol = built_asyncapi_url.scheme

        amqp_url = update_connection_url(
            amqp_url,
            reconnect_interval=reconnect_interval,
            fail_fast=None if fail_fast is EMPTY else fail_fast,
        )

        if connection is not None and not isinstance(connection, ConnectionPool):
            msg = "RabbitBroker(connection=...) requires a ConnectionPool. See https://faststream.ag2.ai/latest/rabbit/connection/#choosing-a-connection"
            raise SetupError(msg)

        self._operations = OperationTracker()
        self._connections = ConnectionManager(
            self._create_connection, default_pool=connection
        )
        self._stop_task: asyncio.Task[None] | None = None
        self._channels = ChannelManagerImpl(
            default_channel, connections=self._connections
        )
        declarer = RabbitDeclarerImpl(self._channels)
        self._channels.on_channel_close = declarer.forget_channel

        producer = AioPikaFastProducerImpl(
            declarer=declarer,
            operations=self._operations,
            default_pool=connection,
            decoder=decoder,
            parser=parser,
            id_generator=id_generator,
        )

        super().__init__(
            # connection args
            url=str(amqp_url),
            ssl_context=security_args.get("ssl_context"),
            timeout=timeout,
            # Basic args
            routers=routers,
            config=RabbitBrokerConfig(
                channel_manager=self._channels,
                connection=connection,
                publisher_connection=publisher_connection,
                subscriber_connection=subscriber_connection,
                producer=producer,
                declarer=declarer,
                app_id=app_id,
                virtual_host=built_asyncapi_url.path,
                # both args
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                broker_codec=codec,
                logger=make_rabbit_logger_state(
                    logger=logger,
                    log_level=log_level,
                ),
                fd_config=FastDependsConfig(
                    use_fastdepends=apply_types,
                    serializer=serializer,
                    provider=provider or dependency_provider,
                    context=context or ContextRepo(),
                ),
                # subscriber args
                broker_dependencies=dependencies,
                graceful_timeout=graceful_timeout,
                ack_policy=ack_policy,
                id_generator=id_generator,
                extra_context={
                    "broker": self,
                },
                underlying_driver_annotations=underlying_driver_annotations or {},
            ),
            specification=BrokerSpec(
                description=description,
                url=[specification_url],
                protocol=protocol or built_asyncapi_url.scheme,
                protocol_version=protocol_version,
                security=security,
                tags=tags,
            ),
        )

        self._on_close = tuple(on_close) if on_close is not None else ()
        self._on_reconnected = tuple(on_reconnected) if on_reconnected is not None else ()

    @property
    def _channel(self) -> "RobustChannel | None":
        handler = self.context.get_local("handler_")
        if isinstance(handler, RabbitSubscriber) and handler.consumer_channel is not None:
            return handler.consumer_channel
        return self._channels.primary

    @property
    def _handler_connection(self) -> "AbstractRobustConnection | None":
        handler = self.context.get_local("handler_")
        if (
            isinstance(handler, RabbitSubscriber)
            and handler.consumer_connection is not None
        ):
            return handler.consumer_connection
        if isinstance(self._connection, Pool):
            return None
        return self._connection

    async def _create_connection(
        self,
        source: "Connection | ConnectionPool | None",
    ) -> "RobustConnection":
        kwargs = self._connection_kwargs
        url = URL(kwargs["url"])
        timeout = kwargs["timeout"]
        if source is not None:
            url = update_connection_url(
                url,
                name=source.name,
                heartbeat=source.heartbeat,
                reconnect_interval=source.reconnect_interval,
                fail_fast=source.fail_fast,
            )
            if source.timeout is not EMPTY:
                timeout = source.timeout

        connection = RobustConnection(url, ssl_context=kwargs["ssl_context"])
        # aio-pika starts a reconnect task before the first connection is ready.
        try:
            await connection.connect(timeout=timeout)
        except (Exception, asyncio.CancelledError):
            with anyio.CancelScope(shield=True):
                await connection.close()
            raise

        for close_callback in self._on_close:
            connection.close_callbacks.add(close_callback)
        for reconnect_callback in self._on_reconnected:
            connection.reconnect_callbacks.add(reconnect_callback)

        return connection

    @overload
    async def connect(self: "RabbitBroker[None]") -> RobustConnection: ...

    @overload
    async def connect(
        self: "RabbitBroker[ConnectionPool]",
    ) -> Pool[AbstractRobustConnection]: ...

    @overload
    async def connect(self) -> _BrokerConnection: ...

    @override
    async def connect(self) -> _BrokerConnection:
        """Return the primary connection or the broker-wide pool."""
        return await super().connect()

    @override
    async def _connect(self) -> _BrokerConnection:
        connection: _BrokerConnection
        async with AsyncExitStack() as rollback:
            rollback.push_async_callback(self._rollback_connect)
            if (source := self._connections.default_pool) is None:
                connection = await self._connections.open()
                self.config.connect(connection)
                _ = await self._channels.get_channel()
            else:
                connection = self._connections.pool(source)
                self.config.connect(None)
                async with self._channels.acquire():
                    pass
            self._operations.start()
            rollback.pop_all()
        return connection

    async def _rollback_connect(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                await self._connections.close()
            finally:
                self.config.disconnect()

    async def stop(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Optional["TracebackType"] = None,
    ) -> None:
        if self._stop_task is None or self._stop_task.done():
            self._stop_task = asyncio.create_task(self._stop(exc_type, exc_val, exc_tb))
        await asyncio.shield(self._stop_task)

    async def _stop(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Optional["TracebackType"],
    ) -> None:
        self.running = False
        try:
            async with AsyncExitStack() as stack:
                stack.push_async_callback(self._connections.close)
                stack.push_async_callback(self._channels.close)
                stack.push_async_callback(
                    self._operations.drain, self.config.graceful_timeout
                )
                await super().stop(exc_type, exc_val, exc_tb)
        finally:
            self._connection = None
            self.config.disconnect()

    async def start(self) -> None:
        """Connect broker to RabbitMQ and startup all subscribers."""
        owns_connection = self._connection is None
        await self.connect()
        async with AsyncExitStack() as rollback:
            if owns_connection:
                rollback.push_async_callback(self._rollback_start)
            if self._connections.default_pool is None:
                await self.declare_queue(RABBIT_REPLY)
            if self._connections.default_pool is None and not any(
                isinstance(sub, RabbitSubscriber)
                and isinstance(sub.connection, ConnectionPool)
                for sub in self.subscribers
            ):
                await super().start()
            elif not self.running:
                # Declare exchanges before subscribers reserve pool slots.
                for publisher in self.publishers:
                    await publisher.start()
                for subscriber in self.subscribers:
                    await subscriber.start()
                    if not owns_connection:
                        rollback.push_async_callback(subscriber.stop)
                self.running = True
            rollback.pop_all()

    async def _rollback_start(self) -> None:
        with anyio.CancelScope(shield=True):
            await self.stop()

    @override
    async def publish(
        self,
        message: "AioPikaSendableMessage" = None,
        queue: Union["RabbitQueue", str] = "",
        exchange: Union["RabbitExchange", str, None] = None,
        *,
        routing_key: str = "",
        connection: Optional["ConnectionSource"] = EMPTY,
        channel: Optional["Channel"] = None,
        # publish options
        mandatory: bool = True,
        immediate: bool = False,
        timeout: "TimeoutType" = None,
        persist: bool = False,
        reply_to: str | None = None,
        correlation_id: str | None = None,
        # message options
        headers: Optional["HeadersType"] = None,
        content_type: str | None = None,
        content_encoding: str | None = None,
        expiration: Optional["DateType"] = None,
        message_id: str | None = None,
        timestamp: Optional["DateType"] = None,
        message_type: str | None = None,
        user_id: str | None = None,
        priority: int | None = None,
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]:
        """Publish message directly.

        This method allows you to publish message in not AsyncAPI-documented way. You can use it in another frameworks
        applications or to publish messages from time to time.

        Please, use `@broker.publisher(...)` or `broker.publisher(...).publish(...)` instead in a regular way.

        Args:
            message:
                Message body to send.
            queue:
                Message routing key to publish with.
            exchange:
                Target exchange to publish message to.
            connection: Override the publisher connection for this operation.
            channel: Override the default channel settings.
            routing_key:
                Message routing key to publish with. Overrides `queue` option if presented.
            mandatory:
                Client waits for confirmation that the message is placed to some queue. RabbitMQ returns message to client if there is no suitable queue.
            immediate:
                Client expects that there is consumer ready to take the message to work. RabbitMQ returns message to client if there is no suitable consumer.
            timeout:
                Send confirmation time from RabbitMQ.
            persist:
                Restore the message on RabbitMQ reboot.
            reply_to:
                Reply message routing key to send with (always sending to default exchange).
            correlation_id:
                Manual message **correlation_id** setter. **correlation_id** is a useful option to trace messages.
            headers:
                Message headers to store metainformation.
            content_type:
                Message **content-type** header. Used by application, not core RabbitMQ. Will be set automatically if not specified.
            content_encoding:
                Message body content encoding, e.g. **gzip**.
            expiration:
                Message expiration (lifetime) in seconds (or datetime or timedelta).
            message_id:
                Arbitrary message id. Generated automatically if not present.
            timestamp:
                Message publish timestamp. Generated automatically if not presented.
            message_type:
                Application-specific message type, e.g. **orders.created**.
            user_id:
                Publisher connection User ID, validated if set.
            priority:
                The message priority (0 by default).

        Returns:
            An optional `aiormq.abc.ConfirmationFrameType` representing the confirmation frame if RabbitMQ is configured to send confirmations.
        """
        cmd = RabbitPublishCommand(
            message,
            routing_key=publish_routing_key(queue, routing_key),
            connection=self.config.publisher_connection
            if connection is EMPTY
            else connection,
            channel=channel,
            exchange=RabbitExchange.validate(exchange),
            correlation_id=correlation_id or self.config.id_generator(),
            app_id=self.config.app_id,
            mandatory=mandatory,
            immediate=immediate,
            persist=persist,
            reply_to=reply_to,
            headers=headers,
            content_type=content_type,
            content_encoding=content_encoding,
            expiration=expiration,
            message_id=message_id,
            message_type=message_type,
            timestamp=timestamp,
            user_id=user_id,
            timeout=timeout,
            priority=priority,
            _publish_type=PublishType.PUBLISH,
        )

        result: aiormq.abc.ConfirmationFrameType | None = await super()._basic_publish(
            cmd,
            producer=self.config.producer,
        )
        return result

    @override
    async def request(  # type: ignore[override]
        self,
        message: "AioPikaSendableMessage" = None,
        queue: Union["RabbitQueue", str] = "",
        exchange: Union["RabbitExchange", str, None] = None,
        *,
        routing_key: str = "",
        connection: Optional["ConnectionSource"] = EMPTY,
        channel: Optional["Channel"] = None,
        mandatory: bool = True,
        immediate: bool = False,
        timeout: "TimeoutType" = None,
        persist: bool = False,
        # message args
        correlation_id: str | None = None,
        headers: Optional["HeadersType"] = None,
        content_type: str | None = None,
        content_encoding: str | None = None,
        expiration: Optional["DateType"] = None,
        message_id: str | None = None,
        timestamp: Optional["DateType"] = None,
        message_type: str | None = None,
        user_id: str | None = None,
        priority: int | None = None,
    ) -> "RabbitMessage":
        """Make a synchronous request to RabbitMQ.

        This method uses Direct Reply-To pattern to send a message and wait for a reply.
        It is a blocking call and will wait for a reply until timeout.

        Args:
            message: Message body to send.
            queue: Message routing key to publish with.
            exchange: Target exchange to publish message to.
            connection: Override the publisher connection for this operation.
            channel: Override the default channel settings.
            routing_key: Message routing key to publish with. Overrides `queue` option if presented.
            mandatory: Client waits for confirmation that the message is placed to some queue.
            RabbitMQ returns message to client if there is no suitable queue.
            immediate: Client expects that there is a consumer ready to take the message to work.
            RabbitMQ returns message to client if there is no suitable consumer.
            timeout: Send confirmation time from RabbitMQ.
            persist: Restore the message on RabbitMQ reboot.
            correlation_id: Manual message **correlation_id** setter. **correlation_id** is a useful option to trace messages.
            headers: Message headers to store metainformation.
            content_type: Message **content-type** header. Used by application, not core RabbitMQ.
            Will be set automatically if not specified.
            content_encoding: Message body content encoding, e.g. **gzip**.
            expiration: Message expiration (lifetime) in seconds (or datetime or timedelta).
            message_id: Arbitrary message id. Generated automatically if not present.
            timestamp: Message publish timestamp. Generated automatically if not present.
            message_type: Application-specific message type, e.g. **orders.created**.
            user_id: Publisher connection User ID, validated if set.
            priority: The message priority (0 by default).
        """
        cmd = RabbitPublishCommand(
            message,
            routing_key=publish_routing_key(queue, routing_key),
            connection=self.config.publisher_connection
            if connection is EMPTY
            else connection,
            channel=channel,
            exchange=RabbitExchange.validate(exchange),
            correlation_id=correlation_id or self.config.id_generator(),
            app_id=self.config.app_id,
            mandatory=mandatory,
            immediate=immediate,
            persist=persist,
            headers=headers,
            content_type=content_type,
            content_encoding=content_encoding,
            expiration=expiration,
            message_id=message_id,
            message_type=message_type,
            timestamp=timestamp,
            user_id=user_id,
            timeout=timeout,
            priority=priority,
            _publish_type=PublishType.REQUEST,
        )

        msg: RabbitMessage = await super()._basic_request(
            cmd, producer=self.config.producer
        )
        return msg

    async def declare_queue(self, queue: "RabbitQueue") -> "RobustQueue":
        """Declares queue object in **RabbitMQ**."""
        declarer: RabbitDeclarer = self.config.declarer
        if self._connections.default_pool is None:
            return await declarer.declare_queue(queue)
        with self._operations:
            async with declarer.acquire() as channel:
                return await declarer.declare_queue(queue, physical=channel)

    async def declare_exchange(self, exchange: "RabbitExchange") -> "RobustExchange":
        """Declares exchange object in **RabbitMQ**."""
        declarer: RabbitDeclarer = self.config.declarer
        if self._connections.default_pool is None:
            return await declarer.declare_exchange(exchange)
        with self._operations:
            async with declarer.acquire() as channel:
                return await declarer.declare_exchange(exchange, physical=channel)

    @override
    async def ping(self, timeout: float | None) -> bool:
        if self._connection is None:
            return False
        with anyio.move_on_after(timeout):
            if isinstance(self._connection, Pool):
                try:
                    with self._operations:
                        async with self._connection.acquire() as connection:
                            await connection.connected.wait()
                except (AMQPConnectionError, OSError):
                    return False
            else:
                await self._connection.connected.wait()
            return True
        return False
