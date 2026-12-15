import logging
from abc import abstractmethod
from collections.abc import Callable, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Generic, Optional, TypeAlias, Union, cast

import anyio
from typing_extensions import TypeVar, overload, override

from faststream._internal.endpoint.subscriber import (
    SubscriberSpecification,
    SubscriberUsecase,
)
from faststream._internal.endpoint.subscriber.utils import default_filter
from faststream._internal.types import P_HandlerParams, StreamMsgType, T_HandlerReturn
from faststream.redis.call_wrapper import RedisHandlerCallWrapper
from faststream.redis.message import BaseRedisMsgType
from faststream.redis.publisher.fake import RedisFakePublisher

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from redis.asyncio.client import Redis

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber.call_item import (
        CallsCollection,
    )
    from faststream._internal.types import CustomCallable, Filter
    from faststream.message import StreamMessage as BrokerStreamMessage
    from faststream.redis.configs import RedisBrokerConfig
    from faststream.redis.subscriber.config import RedisSubscriberConfig


TopicName: TypeAlias = bytes
Offset: TypeAlias = bytes

# Delay (seconds) before a subscriber retries after a message-fetch error.
# Shared by all Redis subscriber loops to avoid busy-looping on persistent
# connection errors (e.g. while a Sentinel pool fails over to a new master).
CONSUME_ERROR_BACKOFF_SECONDS = 5


ReaderT = TypeVar("ReaderT", default=Any)


class LogicSubscriber(
    SubscriberUsecase[BaseRedisMsgType, StreamMsgType, "RedisBrokerConfig"],
    Generic[BaseRedisMsgType, StreamMsgType, ReaderT],
):
    """A class to represent a Redis handler."""

    __slots__ = ("config",)

    _outer_config: "RedisBrokerConfig"
    _call_wrapper_class = RedisHandlerCallWrapper

    def __init__(
        self,
        config: "RedisSubscriberConfig[BaseRedisMsgType, StreamMsgType]",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[BaseRedisMsgType, StreamMsgType]",
    ) -> None:
        super().__init__(config, specification, calls)
        self.config = config

    @overload
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> "RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]": ...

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
        "RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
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
        "RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        Callable[
            [Callable[P_HandlerParams, T_HandlerReturn]],
            "RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        ],
    ]:
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn] | Callable[[Callable[P_HandlerParams, T_HandlerReturn]], RedisHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]]",
            super().__call__(
                func,
                filter=filter,
                parser=parser,
                decoder=decoder,
                dependencies=dependencies,
            ),
        )

    @property
    def _client(self) -> "Redis[bytes]":
        return cast("Redis[bytes]", self._outer_config.connection.client)

    def _make_response_publisher(
        self,
        message: StreamMsgType,
    ) -> Sequence["PublisherProto"]:
        return (
            RedisFakePublisher(
                self._outer_config.producer,
                channel=message.reply_to,
                message_format=self.config.message_format,
            ),
        )

    async def _start_consumer(self, reader: ReaderT) -> None:
        await super().start()

        self._post_start()

        start_signal = anyio.Event()

        if self.calls:
            self.tasks_supervisor.add_task(
                self._consume, (reader,), {"start_signal": start_signal}
            )

            with anyio.fail_after(3.0):
                await start_signal.wait()

        else:
            start_signal.set()

    async def _consume(self, reader: ReaderT, /, *, start_signal: anyio.Event) -> None:
        while self.running:
            try:
                await self._get_msgs(reader)

            except Exception as e:  # ruff: ignore[try-except-in-loop]
                self._log(
                    log_level=logging.ERROR,
                    message="Message fetch error",
                    exc_info=e,
                )
                await anyio.sleep(CONSUME_ERROR_BACKOFF_SECONDS)
            finally:
                if not start_signal.is_set():
                    with suppress(Exception):
                        start_signal.set()

    @abstractmethod
    async def _get_msgs(self, reader: ReaderT, /) -> None:
        raise NotImplementedError

    @staticmethod
    def build_log_context(
        message: Optional["BrokerStreamMessage[Any]"],
        channel: str = "",
    ) -> dict[str, str]:
        return {
            "channel": channel,
            "message_id": getattr(message, "message_id", ""),
        }
