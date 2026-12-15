import asyncio
from abc import abstractmethod
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from contextlib import AbstractContextManager, AsyncExitStack, ExitStack, nullcontext
from itertools import chain
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    NamedTuple,
    Optional,
    Union,
    cast,
)
from weakref import ref

from typing_extensions import Self, overload, override

from faststream._internal.endpoint.subscriber.hints import (
    check_context_annotations,
)
from faststream._internal.endpoint.usecase import Endpoint
from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import BatchCodecProto
from faststream._internal.types import (
    Decoder,
    MsgType,
    P_HandlerParams,
    Parser,
    StreamMsgType,
    T_HandlerReturn,
)
from faststream._internal.utils.functions import to_async
from faststream.exceptions import StopConsume, SubscriberNotFound
from faststream.middlewares import AckPolicy, AcknowledgementMiddleware
from faststream.middlewares.logging import CriticalLogMiddleware
from faststream.response import ensure_response

from .call_item import (
    CallsCollection,
    HandlerItem,
)
from .dispatcher import (
    ConcurrentDispatcher,
    ConsumeDispatcherProto,
    DirectDispatcher,
)
from .supervisor import TasksSupervisor
from .utils import MultiLock, default_filter

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.basic_types import Decorator
    from faststream._internal.configs import SubscriberUsecaseConfig
    from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        AsyncFilter,
        BrokerMiddleware,
        CustomCallable,
        Filter,
    )
    from faststream.middlewares import BaseMiddleware
    from faststream.response import Response
    from faststream.specification.schema import SubscriberSpec

    from .specification import SubscriberSpecification


class _CallOptions(NamedTuple):
    parser: Optional["CustomCallable"]
    decoder: Optional["CustomCallable"]
    dependencies: Sequence["Dependant"]
    codec: Optional["CodecProto"] = None


class _AckState(NamedTuple):
    policy: AckPolicy
    auto_ack_disabled: bool


class SubscriberUsecase(Endpoint, Generic[MsgType, StreamMsgType]):
    """A class representing an asynchronous handler."""

    __slots__ = (
        "_ack_state",
        "_call_decorators",
        "_call_options",
        "_decoder",
        "_no_reply",
        "_parser",
        "_stop_task",
        "_subscriber_config",
        "calls",
        "consume_dispatcher",
        "lock",
        "running",
        "specification",
        "tasks_supervisor",
    )

    lock: "AbstractContextManager[Any]"
    graceful_timeout: float | None

    def __init__(
        self,
        config: "SubscriberUsecaseConfig[MsgType, StreamMsgType]",
        specification: "SubscriberSpecification",
        calls: "CallsCollection[MsgType, StreamMsgType]",
    ) -> None:
        """Initialize a new instance of the class."""
        super().__init__(config._outer_config)

        self.calls = calls
        self.specification = specification

        self._no_reply = config.no_reply
        self._parser = config.parser
        self._decoder = config.decoder

        self._subscriber_config = config
        # Set by `_prepare()`. Until then the policy is read from the config on demand,
        # because include_router composes the broker config after this constructor.
        self._ack_state: _AckState | None = None

        self._call_options = _CallOptions(
            parser=None,
            decoder=None,
            dependencies=(),
            codec=None,
        )

        self._call_decorators: tuple[Decorator, ...] = ()

        self.tasks_supervisor = TasksSupervisor(self._outer_config)
        self_ref = ref(self)

        async def consume_func(msg: MsgType) -> Any:
            if (subscriber := self_ref()) is not None:
                return await subscriber.consume(msg)
            return None

        self.consume_dispatcher: ConsumeDispatcherProto[MsgType] = (
            DirectDispatcher(consume_func)
            if config.max_workers <= 1
            else ConcurrentDispatcher(
                self.tasks_supervisor, config.max_workers, consume_func
            )
        )

        self.running = False
        self.lock = nullcontext()
        self._stop_task: asyncio.Task[None] | None = None

    @property
    def _broker_middlewares(self) -> Sequence["BrokerMiddleware[MsgType]"]:
        return self._outer_config.broker_middlewares

    @property
    def ack_policy(self) -> AckPolicy:
        return (self._ack_state or self.__resolve_ack()).policy

    @property
    def __auto_ack_disabled(self) -> bool:
        return (self._ack_state or self.__resolve_ack()).auto_ack_disabled

    def __resolve_ack(self) -> _AckState:
        config = self._subscriber_config
        return _AckState(config.ack_policy, config.auto_ack_disabled)

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.stop()

    def _pre_start(self) -> None:
        """Broker hook: refuse to start with an unsafe configuration.

        Runs before start() changes any state.
        """

    def _setup(self) -> None:
        """Broker hook: derive the state that depends on the composed config."""

    def _prepare(self) -> None:
        """Settle what a start decides once, before any transport opens."""
        self._pre_start()
        # A started consumer keeps this policy until it stops, whatever the config does.
        self._ack_state = self.__resolve_ack()
        self._setup()
        self._build_fastdepends_model()

    def _release(self) -> None:
        """Forget what `_prepare()` settled, so the next start decides again."""
        self._ack_state = None

    async def start(self) -> None:
        """Private method to start subscriber by broker."""
        # Shared with the test broker, which never opens a transport or calls start().
        self._prepare()
        self.lock = MultiLock()
        self._stop_task = None

        await self.consume_dispatcher.start()
        self._outer_config.logger.log(
            f"`{self.specification.call_name}` waiting for messages",
            extra=self.get_log_context(None),
        )

    @property
    def _uses_batch_decoder(self) -> bool:
        return getattr(self._decoder, "__name__", "") == "decode_batch"

    def _get_parser_and_decoder(
        self,
        item_parser: Optional["CustomCallable"] = None,
        item_decoder: Optional["CustomCallable"] = None,
    ) -> tuple[Parser[MsgType, StreamMsgType], Decoder[StreamMsgType]]:
        """Method to resolve parsers with priority.

        First priority
        >>> sub = broker.subscriber()
        >>>
        >>> @sub(parser=P0_parser)
        >>> async def handler(): ...

        Second priority
        >>> sub = broker.subscriber(parser=P1_parser)

        Third priority
        >>> Broker(parser=P2_parser)

        Default parser is `self._parser`.
        So, the final parser object is
        >>> ParserComposition(P0_parser or P1_parser or P2_parser, self._parser)
        """
        if parser := (
            item_parser or self._call_options.parser or self._outer_config.broker_parser
        ):
            async_parser: Parser[MsgType, StreamMsgType] = ParserComposition(
                parser, self._parser
            )
        else:
            async_parser = self._parser

        # Codec takes priority over legacy decoder.
        # Having both is an error — it's ambiguous which takes effect.
        codec = self._call_options.codec or self._outer_config.broker_codec
        decoder = (
            item_decoder
            or self._call_options.decoder
            or self._outer_config.broker_decoder
        )

        if codec and decoder:
            msg = "Cannot use both 'codec' and 'decoder' — 'codec' replaces 'decoder'."
            raise ValueError(msg)

        if codec:
            if self._uses_batch_decoder:
                if isinstance(codec, BatchCodecProto):
                    async_decoder: Decoder[StreamMsgType] = codec.decode_batch
                else:
                    msg = (
                        "Batch subscriber requires a codec implementing BatchCodecProto."
                    )
                    raise ValueError(msg)
            else:
                async_decoder = codec.decode
        elif decoder:
            async_decoder = ParserComposition(decoder, self._decoder)
        else:
            async_decoder = self._decoder

        return async_parser, async_decoder

    def _build_fastdepends_model(self) -> None:
        fd_config = self._outer_config.fd_config
        default_decoder = self._decoder
        if fd_config.wrap_batch_decoder is not None and self._uses_batch_decoder:
            default_decoder = fd_config.wrap_batch_decoder(default_decoder)

        # nothing is injected without FastDepends, and FastAPI builds its own model
        driver_annotations = (
            self._outer_config.resolved_underlying_driver_annotations
            if fd_config.use_fastdepends and not fd_config.get_dependent
            else {}
        )

        for call in self.calls:
            async_parser, async_decoder = self._get_parser_and_decoder(
                call.item_parser, call.item_decoder
            )

            uses_default_decoder = async_decoder is self._decoder
            call._setup(
                parser=async_parser,
                decoder=default_decoder if uses_default_decoder else async_decoder,
                uses_default_decoder=uses_default_decoder,
                config=fd_config,
                broker_dependencies=self._outer_config.broker_dependencies,
                _call_decorators=self._call_decorators,
            )

            if driver_annotations and call.dependant is not None:
                check_context_annotations(call.dependant, driver_annotations)

            call.handler.refresh(with_mock=False)

    def _post_start(self) -> None:
        self.running = True

    async def stop(self, blocking: bool = True) -> None:
        """Stop message consuming.

        Blocks event loop up to graceful_timeout seconds.
        """
        if self._stop_task is None or self._stop_task.done():
            self._stop_task = asyncio.create_task(self._stop())
        if blocking:
            await asyncio.shield(self._stop_task)

    async def _stop(self) -> None:
        try:
            await self._stop_receiving()
        finally:
            # set running false before releasing to stop new message reading
            self.running = False

            # Wait for already consumed messages to be processed
            if isinstance(self.lock, MultiLock):
                await self.lock.wait_release(self._outer_config.graceful_timeout)

            await self.consume_dispatcher.stop()
            await self.tasks_supervisor.stop()

            await self._close_transport()
            self._release()

    async def _stop_receiving(self) -> None:
        """Hook on stop to stop receiving new messages before `consume` starts skipping them."""

    async def _close_transport(self) -> None:
        """Hook on stop to free resources after all tasks are done."""

    def add_call(
        self,
        *,
        parser_: Optional["CustomCallable"],
        decoder_: Optional["CustomCallable"],
        dependencies_: Sequence["Dependant"],
        codec_: Optional["CodecProto"] = None,
    ) -> Self:
        self._call_options = _CallOptions(
            parser=parser_,
            decoder=decoder_,
            dependencies=dependencies_,
            codec=codec_,
        )
        return self

    @overload
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]": ...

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
        "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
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
        "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        Callable[
            [Callable[P_HandlerParams, T_HandlerReturn]],
            "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        ],
    ]:
        total_deps = (*self._call_options.dependencies, *dependencies)
        async_filter = cast(
            "AsyncFilter[StreamMsgType]",
            to_async(filter),
        )

        def real_wrapper(
            func: Callable[P_HandlerParams, T_HandlerReturn],
        ) -> "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]":
            handler = super(SubscriberUsecase, self).__call__(func)
            handler._subscribers.append(self)

            self.calls.add_call(
                HandlerItem[MsgType, StreamMsgType](
                    handler=handler,
                    filter=async_filter,
                    item_parser=parser,
                    item_decoder=decoder,
                    dependencies=total_deps,
                ),
            )

            return handler

        if func is None:
            return real_wrapper

        return real_wrapper(func)

    async def consume(self, msg: MsgType) -> Any:
        """Consume a message asynchronously."""
        if not self.running:
            return None

        try:
            return await self.process_message(msg)

        except StopConsume:
            # Stop handler at StopConsume exception. Non-blocking because if block it
            # always returns with CancellationError since _stop cancels all tasks including this one
            await self.stop(blocking=False)

        except SystemExit:
            # Stop handler at `exit()` call
            await self.stop(blocking=False)

            if app := self._outer_config.context.get("app"):
                app.exit()

        except Exception:  # nosec B110  # ruff: ignore[try-except-pass]
            # All other exceptions were logged by CriticalLogMiddleware
            pass

    async def process_message(self, msg: MsgType) -> "Response":
        """Execute all message processing stages."""
        context = self._outer_config.context
        logger_state = self._outer_config.logger

        async with AsyncExitStack() as stack:
            stack.enter_context(self.lock)

            # Enter context before middlewares
            stack.enter_context(
                context.scopes(
                    (
                        ("handler_", self),
                        ("logger", logger_state.logger.logger),
                        *self._outer_config.extra_context.items(),
                    ),
                ),
            )

            # reserve place for context scope under the middlewares __aexit__
            # because middlewares should be exited before context scope release
            message_scope = stack.enter_context(ExitStack())

            # enter all middlewares
            middlewares: list[BaseMiddleware] = []
            for base_m in self.__build__middlewares_stack():
                middleware = base_m(msg, context=context)
                middlewares.append(middleware)
                await stack.enter_async_context(middleware)

            cache: dict[Any, Any] = {}
            parsing_error: Exception | None = None
            for h in self.calls:
                try:
                    message = await h.is_suitable(msg, cache)
                except Exception as e:
                    parsing_error = e
                    break

                if message is not None:
                    message_scope.enter_context(
                        context.scopes(
                            (
                                ("log_context", self.get_log_context(message)),
                                ("message", message),
                            ),
                        ),
                    )

                    result_msg = ensure_response(
                        await h.call(
                            message=message,
                            # consumer middlewares
                            _extra_middlewares=(
                                m.consume_scope for m in middlewares[::-1]
                            ),
                        ),
                    )

                    if not result_msg.correlation_id:
                        result_msg.correlation_id = message.correlation_id

                    for p in chain(
                        self.__get_response_publisher(message),
                        h.handler._publishers,
                    ):
                        await p._publish(
                            result_msg.as_publish_command(),
                            _extra_middlewares=(
                                m.publish_scope for m in middlewares[::-1]
                            ),
                        )

                    # Return data for tests
                    return result_msg

            # Suitable handler was not found or
            # parsing/decoding exception occurred.
            # Reraise it to catch in tests
            if parsing_error:
                raise parsing_error

            error_msg = f"There is no suitable handler for {msg=}"
            raise SubscriberNotFound(error_msg)

        # An error was raised and processed by some middleware
        return ensure_response(None)

    def __build__middlewares_stack(self) -> tuple["BrokerMiddleware[MsgType]", ...]:
        logger_state = self._outer_config.logger

        if self.__auto_ack_disabled:
            broker_middlewares = (
                CriticalLogMiddleware(logger_state),
                *self._broker_middlewares,
            )

        else:
            broker_middlewares = (
                AcknowledgementMiddleware(
                    logger=logger_state,
                    ack_policy=self.ack_policy,
                    fallback_parser=self._parser,
                ),
                CriticalLogMiddleware(logger_state),
                *self._broker_middlewares,
            )

        return broker_middlewares

    def __get_response_publisher(
        self,
        message: StreamMsgType,
    ) -> Iterable["PublisherProto"]:
        if not message.reply_to or self._no_reply:
            return ()

        return self._make_response_publisher(message)

    @abstractmethod
    def _make_response_publisher(
        self,
        message: StreamMsgType,
    ) -> Iterable["PublisherProto"]:
        raise NotImplementedError

    @abstractmethod
    async def get_one(self, *, timeout: float = 5) -> StreamMsgType | None:
        raise NotImplementedError

    @abstractmethod
    def __aiter__(self) -> AsyncIterator[StreamMsgType]:
        # NOTE: not `async def` on purpose. Implementations are async generators,
        # so calling `__aiter__()` returns the iterator itself, not a coroutine.
        # Declaring it `async` here would type it as `Coroutine[..., AsyncIterator]`,
        # which the `async for` protocol does not accept.
        raise NotImplementedError

    def get_log_context(  # ruff: ignore[no-self-use]
        self,
        message: StreamMsgType | None,
    ) -> dict[str, str]:
        """Generate log context."""
        return {
            "message_id": getattr(message, "message_id", ""),
        }

    def _log(
        self,
        log_level: int | None,
        message: str,
        extra: dict[str, Any] | None = None,
        exc_info: Exception | None = None,
    ) -> None:
        self._outer_config.logger.log(
            message,
            log_level,
            extra=extra,
            exc_info=exc_info,
        )

    def schema(self) -> dict[str, "SubscriberSpec"]:
        self._build_fastdepends_model()
        return self.specification.get_schema()
