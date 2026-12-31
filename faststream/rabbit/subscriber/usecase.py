import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, Sequence
from typing import TYPE_CHECKING, Any, Optional, Union, cast

import anyio
from typing_extensions import overload, override

from faststream._internal.constants import EMPTY
from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    NoOpConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import default_filter
from faststream._internal.endpoint.utils import process_msg
from faststream._internal.types import P_HandlerParams, T_HandlerReturn
from faststream.rabbit.address import (
    as_declared,
    broker_exchange,
    broker_queue,
    broker_queue_routing_key,
)
from faststream.rabbit.call_wrapper import RabbitHandlerCallWrapper
from faststream.rabbit.configs import broker as broker_config
from faststream.rabbit.connection import ConnectionPool
from faststream.rabbit.parser import AioPikaParser
from faststream.rabbit.publisher.fake import RabbitFakePublisher
from faststream.rabbit.schemas import RabbitExchange
from faststream.rabbit.schemas.constants import REPLY_TO_QUEUE_EXCHANGE_DELIMITER

if TYPE_CHECKING:
    from aio_pika import IncomingMessage, RobustChannel, RobustQueue
    from aio_pika.abc import AbstractRobustConnection
    from fast_depends.dependencies import Dependant

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.endpoint.subscriber.specification import (
        SubscriberSpecification,
    )
    from faststream._internal.types import CustomCallable, Filter
    from faststream.message import StreamMessage
    from faststream.rabbit.configs import RabbitBrokerConfig
    from faststream.rabbit.connection import Connection
    from faststream.rabbit.message import RabbitMessage
    from faststream.rabbit.schemas import RabbitQueue

    from .config import RabbitSubscriberConfig


class RabbitSubscriber(
    SubscriberUsecase["IncomingMessage", "StreamMessage[Any]", "RabbitBrokerConfig"],
):
    """A class to handle logic for RabbitMQ message consumption."""

    __slots__ = (
        "__lease",
        "__no_ack",
        "_connection",
        "_consumer_tag",
        "_exchange",
        "_queue",
        "_queue_obj",
        "channel",
        "consume_args",
        "consumer_channel",
        "consumer_connection",
    )

    _call_wrapper_class = RabbitHandlerCallWrapper

    def __init__(
        self,
        config: "RabbitSubscriberConfig",
        specification: "SubscriberSpecification[RabbitBrokerConfig, Any]",
        calls: "CallsCollection[IncomingMessage]",
    ) -> None:
        # Path parameters are captured by the declared key; `^.*?` absorbs any prefix.
        parser = AioPikaParser(
            pattern=as_declared(config._outer_config, config.queue).path_regex,
        )
        config.decoder = parser.decode_message
        config.parser = parser.parse_message
        super().__init__(
            config,
            specification=specification,
            calls=calls,
        )

        self._queue = config.queue
        self._exchange = config.exchange
        self._connection = config.connection

        self.consume_args = config.consume_args or {}

        self.__no_ack = config.ack_first

        self.__lease: contextlib.AsyncExitStack | None = None
        self.consumer_connection: AbstractRobustConnection | None = None
        self.consumer_channel: RobustChannel | None = None
        self._consumer_tag: str | None = None
        self._queue_obj: RobustQueue | None = None
        self.channel = config.channel

    @overload
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]": ...

    @overload
    def __call__(
        self,
        func: None = None,
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> Callable[
        [Callable[P_HandlerParams, T_HandlerReturn]],
        "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
    ]: ...

    @override
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn] | None = None,
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> Union[
        "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        Callable[
            [Callable[P_HandlerParams, T_HandlerReturn]],
            "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        ],
    ]:
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn] | Callable["
            "[Callable[P_HandlerParams, T_HandlerReturn]], "
            "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]]",
            super().__call__(
                func,
                filter=filter,
                parser=parser,
                decoder=decoder,
                dependencies=dependencies,
            ),
        )

    @property
    def app_id(self) -> str | None:
        return self._outer_config.app_id

    @property
    def connection(self) -> "Connection | ConnectionPool | None":
        if self._connection is not EMPTY:
            return self._connection
        for config in broker_config.connection_defaults(self._outer_config):
            if config.subscriber_connection is not EMPTY:
                return config.subscriber_connection
        return None

    @property
    def queue(self) -> "RabbitQueue":
        return broker_queue(self._outer_config, self._queue)

    @property
    def exchange(self) -> "RabbitExchange":
        return broker_exchange(self._outer_config, self._exchange)

    @property
    def declared_queue(self) -> "RabbitQueue":
        return as_declared(self._outer_config, self._queue)

    def routing(self) -> str:
        return broker_queue_routing_key(self._outer_config, self._queue)

    @override
    async def start(self) -> None:
        """Starts the consumer for the RabbitMQ queue."""
        if self.__lease is not None:
            return

        await super().start()
        manager = self._outer_config.channel_manager
        connection = self.connection
        if manager.default_pool is not None or isinstance(connection, ConnectionPool):
            async with contextlib.AsyncExitStack() as stack:
                (
                    self.consumer_connection,
                    self.consumer_channel,
                ) = await stack.enter_async_context(
                    manager.acquire_subscriber(
                        connection=connection, channel=self.channel
                    )
                )
                stack.callback(self._clear_consumer)
                await self._start_consumer(self.consumer_channel)
                self.__lease = stack.pop_all()
        elif connection is not None:
            async with manager.acquire(
                connection=connection, channel=self.channel
            ) as physical:
                await self._start_consumer(physical)
        else:
            await self._start_consumer(None)

    async def _start_consumer(self, physical: "RobustChannel | None") -> None:
        queue_to_bind = self.queue
        exchange_to_bind = self.exchange

        declarer = self._outer_config.declarer

        exchange = None
        bind = queue_to_bind.declare and bool(exchange_to_bind.name)
        queue = await declarer.declare_queue(
            queue_to_bind, channel=self.channel, physical=physical
        )
        if bind:
            exchange = await declarer.declare_exchange(
                exchange_to_bind, channel=self.channel, physical=physical
            )
        self._queue_obj = queue
        if exchange is not None:
            await queue.bind(
                exchange,
                routing_key=queue_to_bind.routing(),
                arguments=queue_to_bind.bind_arguments,
                timeout=queue_to_bind.timeout,
                robust=queue_to_bind.robust,
            )

        if self.calls:
            self._consumer_tag = await self._queue_obj.consume(
                # NOTE: aio-pika expects AbstractIncomingMessage, not IncomingMessage
                self.consume_dispatcher.dispatch,  # type: ignore[arg-type]
                no_ack=self.__no_ack,
                arguments=self.consume_args,
            )

        self._post_start()

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return NoOpConsumeManager()

    @override
    async def _stop_receiving(self) -> None:
        self.running = False  # requeue messages dispatched awaiting cancelling queue
        if self._queue_obj is not None and self._consumer_tag is not None:
            if not self._queue_obj.channel.is_closed:
                await self._queue_obj.cancel(self._consumer_tag)
            self._consumer_tag = None

    @override
    async def _close_transport(self) -> None:
        if self.__lease is not None:
            await self.__lease.aclose()
            self.__lease = None
        else:
            self._queue_obj = None

    def _clear_consumer(self) -> None:
        self._queue_obj = None
        self._consumer_tag = None
        self.consumer_connection = None
        self.consumer_channel = None

    @override
    async def _process_message_on_shutdown(self, msg: "IncomingMessage") -> Any:
        if self.__no_ack:
            return await self.process_message(msg)
        await msg.reject(requeue=True)
        return None

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
        no_ack: bool = True,
    ) -> "RabbitMessage | None":
        assert self._queue_obj, "You should start subscriber at first."
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        sleep_interval = timeout / 10

        raw_message: IncomingMessage | None = None
        with (
            contextlib.suppress(asyncio.exceptions.CancelledError),
            anyio.move_on_after(timeout),
        ):
            while (  # ruff: ignore[async-busy-wait]
                raw_message := await self._queue_obj.get(
                    fail=False,
                    no_ack=no_ack,
                    timeout=timeout,
                )
            ) is None:
                await anyio.sleep(sleep_interval)

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        msg: RabbitMessage | None = await process_msg(  # type: ignore[assignment]
            msg=raw_message,
            middlewares=(
                m(raw_message, context=context) for m in self._broker_middlewares
            ),
            parser=async_parser,
            decoder=async_decoder,
        )
        return msg

    @override
    async def __aiter__(self) -> AsyncIterator["RabbitMessage"]:
        assert self._queue_obj, "You should start subscriber at first."
        assert not self.calls, (
            "You can't use iterator method if subscriber has registered handlers."
        )

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        async with self._queue_obj.iterator() as queue_iter:
            async for raw_message in queue_iter:
                raw_message = cast("IncomingMessage", raw_message)

                yield cast(  # ruff: ignore[yield-in-context-manager-in-async-generator]
                    "RabbitMessage",
                    await process_msg(
                        msg=raw_message,
                        middlewares=(
                            m(raw_message, context=context)
                            for m in self._broker_middlewares
                        ),
                        parser=async_parser,
                        decoder=async_decoder,
                    ),
                )

    def _make_response_publisher(
        self,
        message: "StreamMessage[Any]",
    ) -> Sequence["PublisherProto"]:
        if REPLY_TO_QUEUE_EXCHANGE_DELIMITER in message.reply_to:
            queue_name, exchange_name = message.reply_to.split(
                REPLY_TO_QUEUE_EXCHANGE_DELIMITER, 2
            )
            publisher = RabbitFakePublisher(
                self._outer_config.producer,
                app_id=self.app_id,
                reply_channel=self.consumer_channel,
                routing_key=queue_name,
                exchange=RabbitExchange.validate(exchange_name),
            )
        else:
            publisher = RabbitFakePublisher(
                self._outer_config.producer,
                app_id=self.app_id,
                reply_channel=self.consumer_channel,
                routing_key=message.reply_to,
                exchange=RabbitExchange(),
            )

        return (publisher,)

    @staticmethod
    def build_log_context(
        message: Optional["StreamMessage[Any]"],
        queue: "RabbitQueue",
        exchange: Optional["RabbitExchange"] = None,
    ) -> dict[str, str]:
        return {
            "queue": queue.name,
            "exchange": getattr(exchange, "name", ""),
            "message_id": getattr(message, "message_id", ""),
        }

    def get_log_context(
        self,
        message: Optional["StreamMessage[Any]"],
    ) -> dict[str, str]:
        return self.build_log_context(
            message=message,
            # The log has always named the queue as declared, prefix left out.
            queue=self.declared_queue,
            exchange=self.exchange,
        )
