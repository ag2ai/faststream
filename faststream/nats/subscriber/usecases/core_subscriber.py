from collections.abc import AsyncIterator
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Optional, cast

from nats.errors import TimeoutError
from typing_extensions import override

from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    ManualCleanupConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import weak_method
from faststream._internal.endpoint.utils import process_msg
from faststream.nats.parser import NatsParser

from .basic import DefaultSubscriber

if TYPE_CHECKING:
    from nats.aio.msg import Msg
    from nats.aio.subscription import Subscription

    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.nats.message import NatsMessage
    from faststream.nats.subscriber.config import NatsSubscriberConfig


class CoreSubscriber(DefaultSubscriber["Msg"]):
    __slots__ = ("queue",)

    subscription: Optional["Subscription"]
    _fetch_sub: Optional["Subscription"]

    def __init__(
        self,
        config: "NatsSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[Msg]",
        *,
        queue: str,
    ) -> None:
        parser = NatsParser(
            pattern=config.subject,
            is_ack_disabled=True,  # core subscriber has no ack policy
        )
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)

        self.queue = queue

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "NatsMessage | None":
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        if self._fetch_sub is None:
            fetch_sub = self._fetch_sub = await self.connection.subscribe(
                subject=self.subject.broker_address,
                queue=self.queue,
                **self.extra_options,
            )
        else:
            fetch_sub = self._fetch_sub

        try:
            raw_message = await fetch_sub.next_msg(timeout=timeout)
        except TimeoutError:
            return None

        context = self._outer_config.context

        async_parser, async_decoder = self._get_parser_and_decoder()

        return cast(
            "NatsMessage",
            await process_msg(
                msg=raw_message,
                middlewares=(
                    m(raw_message, context=context) for m in self._broker_middlewares
                ),
                parser=async_parser,
                decoder=async_decoder,
            ),
        )

    @override
    async def __aiter__(self) -> AsyncIterator["NatsMessage"]:
        assert not self.calls, (
            "You can't use iterator if subscriber has registered handlers."
        )

        if self._fetch_sub is None:
            fetch_sub = self._fetch_sub = await self.connection.subscribe(
                subject=self.subject.broker_address,
                queue=self.queue,
                **self.extra_options,
            )
        else:
            fetch_sub = self._fetch_sub

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        async for raw_message in fetch_sub.messages:
            yield cast(
                "NatsMessage",
                await process_msg(
                    msg=raw_message,
                    middlewares=(
                        m(raw_message, context=context) for m in self._broker_middlewares
                    ),
                    parser=async_parser,
                    decoder=async_decoder,
                ),
            )

    async def _create_subscription(self) -> None:
        """Create NATS subscription and start consume task."""
        if self.subscription:
            return

        self.subscription = await self.connection.subscribe(
            subject=self.subject.broker_address,
            queue=self.queue,
            cb=self.consume_dispatcher.dispatch,
            **self.extra_options,
        )

    async def _drain(self) -> None:
        if self.subscription:
            # At this step ignore errors so the rest of shutdown runs;
            # and after other shutdown steps, _close_transport still raises them
            with suppress(Exception):
                await self.subscription.drain()  # type: ignore[no-untyped-call]
                self.subscription = None

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return ManualCleanupConsumeManager(weak_method(self._drain))

    def get_log_context(
        self,
        message: Optional["StreamMessage[Msg]"],
    ) -> dict[str, str]:
        """Log context factory using in `self.consume` scope.

        Args:
            message: Message which we are building context for
        """
        return self.build_log_context(
            message=message,
            subject=self.subject.template,
            queue=self.queue,
        )
