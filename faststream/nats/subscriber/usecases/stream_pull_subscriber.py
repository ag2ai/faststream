import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress
from time import monotonic
from typing import TYPE_CHECKING, Any, Optional, cast

import anyio
from nats.aio.msg import Msg
from nats.errors import ConnectionClosedError, Error, TimeoutError
from nats.js import api
from nats.js.errors import ServiceUnavailableError
from typing_extensions import override

from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    LoopBasedConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import weak_method
from faststream._internal.endpoint.utils import process_msg
from faststream.nats.parser import (
    BatchParser,
)

from .basic import DefaultSubscriber
from .stream_basic import StreamSubscriber

if TYPE_CHECKING:
    from nats.js import JetStreamContext

    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.nats.message import NatsMessage
    from faststream.nats.schemas import JStream, PullSub
    from faststream.nats.subscriber.config import NatsSubscriberConfig


class PullStreamSubscriber(StreamSubscriber):
    __slots__ = ("pull_sub",)

    subscription: Optional["JetStreamContext.PullSubscription"]
    consume_manager: LoopBasedConsumeManager[list[Msg]] | LoopBasedConsumeManager[Msg]

    def __init__(
        self,
        config: "NatsSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[Msg]",
        *,
        queue: str,
        pull_sub: "PullSub",
        stream: "JStream",
    ) -> None:
        super().__init__(
            config,
            specification,
            calls,
            # basic args
            queue=queue,
            stream=stream,
        )

        self.pull_sub = pull_sub

    @override
    async def _create_subscription(self) -> None:
        if self.subscription:
            return

        self.subscription = await self.jetstream.pull_subscribe(
            subject=self.subject.broker_address,
            config=self.config,
            **self.extra_options,
        )

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return LoopBasedConsumeManager(
            fetch_funcs=(weak_method(self._fetch_for_consume),),
            consume_func=weak_method(self._consume_batch),
            tasks_supervisor=self.tasks_supervisor,
        )

    async def _consume_batch(self, msgs: list[Msg]) -> None:
        async with anyio.create_task_group() as tg:
            for msg in msgs:
                _ = tg.start_soon(self.consume_dispatcher.dispatch, msg)

    async def _fetch_for_consume(self) -> tuple[list[Msg]] | None:
        assert self.subscription
        with (
            suppress(TimeoutError, ConnectionClosedError, ServiceUnavailableError),
            self.consume_manager.shutdown_cancel_scope(),
        ):
            if msgs := await self.subscription.fetch(
                batch=self.pull_sub.batch_size,
                timeout=self.pull_sub.timeout,
                min_pending=self.pull_sub.min_pending,
                min_ack_pending=self.pull_sub.min_ack_pending,
            ):
                return (msgs,)
        return None

    @override
    async def get_one(self, *, timeout: float = 5) -> Optional["NatsMessage"]:
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        if not self._fetch_sub:
            extra_options = {
                "pending_bytes_limit": self.extra_options["pending_bytes_limit"],
                "pending_msgs_limit": self.extra_options["pending_msgs_limit"],
                "durable": self.extra_options["durable"],
                "stream": self.extra_options["stream"],
            }
            if inbox_prefix := self.extra_options.get("inbox_prefix"):
                extra_options["inbox_prefix"] = inbox_prefix

            if priority_group := self.extra_options.get("priority_group"):
                extra_options["priority_group"] = priority_group

            self._fetch_sub = await self.jetstream.pull_subscribe(
                subject=self.subject.broker_address,
                config=self.config,
                **extra_options,
            )

        try:
            raw_message = (
                await self._fetch_sub.fetch(
                    batch=1,
                    timeout=timeout,
                    min_pending=self.pull_sub.min_pending,
                    min_ack_pending=self.pull_sub.min_ack_pending,
                )
            )[0]
        except (TimeoutError, ConnectionClosedError):
            return None

        context = self._outer_config.fd_config.context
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

        if not self._fetch_sub:
            extra_options = {
                "pending_bytes_limit": self.extra_options["pending_bytes_limit"],
                "pending_msgs_limit": self.extra_options["pending_msgs_limit"],
                "durable": self.extra_options["durable"],
                "stream": self.extra_options["stream"],
            }
            if inbox_prefix := self.extra_options.get("inbox_prefix"):
                extra_options["inbox_prefix"] = inbox_prefix

            if priority_group := self.extra_options.get("priority_group"):
                extra_options["priority_group"] = priority_group

            self._fetch_sub = await self.jetstream.pull_subscribe(
                subject=self.subject.broker_address,
                config=self.config,
                **extra_options,
            )

        context = self._outer_config.fd_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        while True:
            raw_message = (
                await self._fetch_sub.fetch(
                    batch=1,
                    timeout=None,
                    min_pending=self.pull_sub.min_pending,
                    min_ack_pending=self.pull_sub.min_ack_pending,
                )
            )[0]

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


class ConcurrentPullStreamSubscriber(PullStreamSubscriber):
    __slots__ = ("fetch_lock", "max_workers")

    def __init__(self, config: "NatsSubscriberConfig", *args: Any, **kwargs: Any) -> None:
        self.max_workers = config.max_workers
        self.fetch_lock = asyncio.Lock()
        config.max_workers = 1
        super().__init__(config, *args, **kwargs)

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return LoopBasedConsumeManager(
            fetch_funcs=(weak_method(self._fetch_for_consume_one),) * self.max_workers,
            consume_func=self.consume_dispatcher.dispatch,
            tasks_supervisor=self.tasks_supervisor,
        )

    async def _fetch_for_consume_one(self) -> list[Msg] | None:
        assert self.subscription
        with (
            suppress(TimeoutError, ConnectionClosedError, ServiceUnavailableError),
            self.consume_manager.shutdown_cancel_scope(),
        ):
            async with self.fetch_lock:
                # Batch fetches can leave extra server pulls active (see issue #2563).
                return await self.subscription.fetch(
                    batch=1,
                    timeout=self.pull_sub.timeout,
                    min_pending=self.pull_sub.min_pending,
                    min_ack_pending=self.pull_sub.min_ack_pending,
                )
        return None


class BatchPullStreamSubscriber(
    DefaultSubscriber[list["Msg"]],
):
    """Batch-message consumer class."""

    __slots__ = ("pull_sub", "stream")

    subscription: Optional["JetStreamContext.PullSubscription"]
    _fetch_sub: Optional["JetStreamContext.PullSubscription"]
    consume_manager: LoopBasedConsumeManager[list[Msg]]

    def __init__(
        self,
        config: "NatsSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[list[Msg]]",
        *,
        stream: "JStream",
        pull_sub: "PullSub",
    ) -> None:
        parser = BatchParser(pattern=config.subject)
        config.decoder = parser.decode_batch
        config.parser = parser.parse_batch
        super().__init__(config, specification, calls)

        self.stream = stream
        self.pull_sub = pull_sub

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5,
    ) -> Optional["NatsMessage"]:
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        if not self._fetch_sub:
            fetch_sub = self._fetch_sub = await self.jetstream.pull_subscribe(
                subject=self.subject.broker_address,
                config=self.config,
                **self.extra_options,
            )
        else:
            fetch_sub = self._fetch_sub

        try:
            raw_message = await fetch_sub.fetch(
                batch=1,
                timeout=timeout,
                min_pending=self.pull_sub.min_pending,
                min_ack_pending=self.pull_sub.min_ack_pending,
            )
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

        if not self._fetch_sub:
            fetch_sub = self._fetch_sub = await self.jetstream.pull_subscribe(
                subject=self.subject.broker_address,
                config=self.config,
                **self.extra_options,
            )
        else:
            fetch_sub = self._fetch_sub

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        while True:
            raw_message = await fetch_sub.fetch(
                batch=1,
                min_pending=self.pull_sub.min_pending,
                min_ack_pending=self.pull_sub.min_ack_pending,
            )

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

    @override
    async def _create_subscription(self) -> None:
        if self.subscription:
            return

        self.subscription = await self.jetstream.pull_subscribe(
            subject=self.subject.broker_address,
            config=self.config,
            **self.extra_options,
        )

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return LoopBasedConsumeManager(
            fetch_funcs=(weak_method(self._fetch_for_consume),),
            consume_func=self.consume_dispatcher.dispatch,
            tasks_supervisor=self.tasks_supervisor,
        )

    @override
    async def _process_message_on_shutdown(self, msg: list[Msg]) -> Any:
        if self.config.ack_policy in {api.AckPolicy.NONE, api.AckPolicy.FLOW_CONTROL}:
            return await self.process_message(msg)

        for m in msg:
            if not m._ackd:
                with suppress(Error):
                    await m.nak()
        return None

    async def _fetch_for_consume(self) -> tuple[list[Msg]] | None:
        assert self.subscription

        batch_size = self.pull_sub.batch_size
        timeout = self.pull_sub.timeout
        deadline = monotonic() + timeout if timeout is not None else None
        messages: list[Msg] = []
        remaining = None if deadline is None else deadline - monotonic()

        # nats-py may return a partial batch before timeout; keep fetching.
        # See https://github.com/nats-io/nats.py/issues/1034.
        with self.consume_manager.shutdown_cancel_scope():
            while (
                len(messages) < batch_size
                and (remaining is None or remaining > 0)
                and self.running
            ):
                try:
                    messages += await self.subscription.fetch(
                        batch=batch_size - len(messages),
                        timeout=remaining,
                        min_pending=self.pull_sub.min_pending,
                        min_ack_pending=self.pull_sub.min_ack_pending,
                    )
                except TimeoutError:
                    break
                except (ConnectionClosedError, ServiceUnavailableError):
                    # Unprocessed messages stay unacknowledged for server redelivery.
                    messages.clear()
                    break

                remaining = None if deadline is None else deadline - monotonic()
        return (messages,) if messages else None
