from abc import abstractmethod
from collections.abc import Callable, Iterable, Sequence
from contextlib import suppress
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Optional,
    Union,
    cast,
)

from nats.errors import BadSubscriptionError
from typing_extensions import overload, override

from faststream._internal.endpoint.subscriber.usecase import SubscriberUsecase
from faststream._internal.endpoint.subscriber.utils import default_filter
from faststream._internal.types import MsgType, P_HandlerParams, T_HandlerReturn
from faststream._internal.utils.path import Address
from faststream.nats.call_wrapper import NatsHandlerCallWrapper
from faststream.nats.publisher.fake import NatsFakePublisher
from faststream.nats.schemas.js_stream import NATS_ADDRESS_SYNTAX
from faststream.nats.subscriber.adapters import (
    Unsubscriptable,
)

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from nats.aio.client import Client
    from nats.aio.subscription import Subscription
    from nats.js import JetStreamContext

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.types import CustomCallable, Filter
    from faststream.message import StreamMessage
    from faststream.nats.configs import NatsBrokerConfig
    from faststream.nats.subscriber.config import NatsSubscriberConfig


class LogicSubscriber(
    SubscriberUsecase[MsgType, "StreamMessage[Any]", "NatsBrokerConfig"],
    Generic[MsgType],
):
    """Basic class for all NATS Subscriber types (KeyValue, ObjectStorage, Core & JetStream)."""

    __slots__ = ("_fetch_sub", "_subject", "config", "extra_options", "subscription")

    subscription: Unsubscriptable | None
    _fetch_sub: Unsubscriptable | None
    _call_wrapper_class = NatsHandlerCallWrapper

    def __init__(
        self,
        config: "NatsSubscriberConfig",
        specification: "SubscriberSpecification[NatsBrokerConfig, Any]",
        calls: "CallsCollection[MsgType]",
    ) -> None:
        super().__init__(config, specification, calls)

        self._subject = config.subject
        self.config = config.sub_config

        self.extra_options = config.extra_options or {}

        self._fetch_sub = None
        self.subscription = None

    @overload
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]": ...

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
        "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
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
        "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        Callable[
            [Callable[P_HandlerParams, T_HandlerReturn]],
            "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        ],
    ]:
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn] | Callable["
            "[Callable[P_HandlerParams, T_HandlerReturn]], "
            "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]]",
            super().__call__(
                func,
                filter=filter,
                parser=parser,
                decoder=decoder,
                dependencies=dependencies,
            ),
        )

    @property
    def subject(self) -> "Address":
        """The subject this Subscriber was declared with, and its Broker address."""
        return Address(self._subject, NATS_ADDRESS_SYNTAX).add_prefix(
            self._outer_config.prefix,
        )

    @property
    def filter_subjects(self) -> list[str]:
        prefix = self._outer_config.prefix
        return [f"{prefix}{subject}" for subject in (self.config.filter_subjects or ())]

    @property
    def connection(self) -> "Client":
        return self._outer_config.connection_state.connection

    @property
    def jetstream(self) -> "JetStreamContext":
        return self._outer_config.connection_state.stream

    async def start(self) -> None:
        """Create NATS subscription."""
        await super().start()

        if self.calls:
            await self._create_subscription()

        self._post_start()

    @override
    async def _close_transport(self) -> None:
        """Clean up handler subscription."""
        if self.subscription is not None:
            # BadSubscriptionError happens when drain was called and cancelled by timeout.
            with suppress(BadSubscriptionError):
                await self.subscription.unsubscribe()
            self.subscription = None

        if self._fetch_sub is not None:
            await self._fetch_sub.unsubscribe()
            self._fetch_sub = None

    @abstractmethod
    async def _create_subscription(self) -> None:
        """Create NATS subscription object to consume messages."""
        raise NotImplementedError

    @staticmethod
    def build_log_context(
        message: Optional["StreamMessage[MsgType]"],
        subject: str,
        *,
        queue: str = "",
        stream: str = "",
    ) -> dict[str, str]:
        """Static method to build log context out of `self.consume` scope."""
        return {
            "subject": subject,
            "queue": queue,
            "stream": stream,
            "message_id": getattr(message, "message_id", ""),
        }

    @property
    def _resolved_subject_string(self) -> str:
        return self.subject.template or ", ".join(self.filter_subjects or ())


class DefaultSubscriber(LogicSubscriber[MsgType]):
    """Basic class for Core & JetStream Subscribers."""

    __slots__ = ()

    def _make_response_publisher(
        self,
        message: "StreamMessage[Any]",
    ) -> Iterable["PublisherProto"]:
        """Create Publisher objects to use it as one of `publishers` in `self.consume` scope."""
        return (
            NatsFakePublisher(
                producer=self._outer_config.producer,
                subject=message.reply_to,
            ),
        )

    def get_log_context(
        self,
        message: Optional["StreamMessage[MsgType]"],
    ) -> dict[str, str]:
        """Log context factory using in `self.consume` scope."""
        return self.build_log_context(
            message=message,
            subject=self.subject.template,
        )


async def drain_subscription(subscription: "Subscription") -> None:
    # manually fixes https://github.com/nats-io/nats.py/issues/1157
    try:
        await subscription.drain()  # type: ignore[no-untyped-call]
    finally:
        if stop_processing_func := getattr(subscription, "_stop_processing", None):
            stop_processing_func()
        if (
            remove_sub_func := getattr(
                getattr(subscription, "_conn", None), "_remove_sub", None
            )
        ) and (sub_id := getattr(subscription, "_id", None)) is not None:
            remove_sub_func(sub_id)
