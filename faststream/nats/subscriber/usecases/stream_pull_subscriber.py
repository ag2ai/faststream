from collections.abc import AsyncIterator
from contextlib import suppress
from time import monotonic
from typing import TYPE_CHECKING, Any, Optional, cast

import anyio
from nats.errors import ConnectionClosedError, TimeoutError
from nats.js.errors import ServiceUnavailableError
from typing_extensions import override

from faststream._internal.endpoint.utils import process_msg
from faststream.nats.parser import (
    BatchParser,
)

from .basic import DefaultSubscriber
from .stream_basic import StreamSubscriber

if TYPE_CHECKING:
    from nats.aio.msg import Msg
    from nats.js import JetStreamContext

    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.nats.message import NatsMessage
    from faststream.nats.schemas import JStream, PullSub
    from faststream.nats.subscriber.config import NatsSubscriberConfig


class PullStreamSubscriber(StreamSubscriber):
    __slots__ = ("pull_sub",)

    subscription: Optional["JetStreamContext.PullSubscription"]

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
        """Create NATS subscription and start consume task."""
        if self.subscription:
            return

        self.subscription = await self.jetstream.pull_subscribe(
            subject=self.subject.broker_address,
            config=self.config,
            **self.extra_options,
        )
        self.tasks_supervisor.add_task(self._consume_pull)

    async def _consume_pull(self) -> None:
        """Endless task consuming messages using NATS Pull subscriber."""
        assert self.subscription
        while self.running:  # pragma: no branch
            messages = []
            with suppress(TimeoutError, ConnectionClosedError, ServiceUnavailableError):
                messages = await self.subscription.fetch(
                    batch=self.pull_sub.batch_size,
                    timeout=self.pull_sub.timeout,
                    min_pending=self.pull_sub.min_pending,
                    min_ack_pending=self.pull_sub.min_ack_pending,
                    priority=self.pull_sub.priority,
                )

            if messages:
                async with anyio.create_task_group() as tg:
                    for msg in messages:
                        _ = tg.start_soon(self.consume_dispatcher.dispatch, msg)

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
                    priority=self.pull_sub.priority,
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
                    priority=self.pull_sub.priority,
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
    __slots__ = ("limiter",)

    def __init__(self, config: "NatsSubscriberConfig", *args: Any, **kwargs: Any) -> None:
        self.limiter = anyio.Semaphore(config.max_workers)
        config.max_workers = 1
        super().__init__(config, *args, **kwargs)

    @override
    async def _consume_pull(self) -> None:
        """Hold a worker slot from the pull request through message processing."""
        if not self.running:
            return

        assert self.subscription
        fetch_error: Exception | None = None

        async with anyio.create_task_group() as tg:
            while self.running:  # pragma: no branch
                await self.limiter.acquire()
                slot_reserved = True

                try:
                    if not self.running:
                        continue

                    try:
                        # Batch fetches can leave extra server pulls active (see issue #2563).
                        (msg,) = await self.subscription.fetch(
                            batch=1,
                            timeout=self.pull_sub.timeout,
                            min_pending=self.pull_sub.min_pending,
                            min_ack_pending=self.pull_sub.min_ack_pending,
                            priority=self.pull_sub.priority,
                        )
                    except (
                        TimeoutError,
                        ConnectionClosedError,
                        ServiceUnavailableError,
                    ):
                        continue
                    except Exception as exc:
                        fetch_error = exc
                        break

                    _ = tg.start_soon(self._consume_with_release, msg)
                    slot_reserved = False

                finally:
                    if slot_reserved:
                        self.limiter.release()

        if fetch_error is not None and self.running:
            raise fetch_error

    async def _consume_with_release(
        self,
        msg: "Msg",
    ) -> None:
        """Release reserved capacity only after message processing finishes."""
        try:
            await self.consume_dispatcher.dispatch(msg)
        finally:
            self.limiter.release()


class BatchPullStreamSubscriber(
    DefaultSubscriber[list["Msg"]],
):
    """Batch-message consumer class."""

    __slots__ = ("pull_sub", "stream")

    subscription: Optional["JetStreamContext.PullSubscription"]
    _fetch_sub: Optional["JetStreamContext.PullSubscription"]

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
                priority=self.pull_sub.priority,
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
                priority=self.pull_sub.priority,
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
        """Create NATS subscription and start consume task."""
        if self.subscription:
            return

        self.subscription = await self.jetstream.pull_subscribe(
            subject=self.subject.broker_address,
            config=self.config,
            **self.extra_options,
        )
        self.tasks_supervisor.add_task(self._consume_pull)

    async def _consume_pull(self) -> None:
        """Endless task consuming messages using NATS Pull subscriber."""
        assert self.subscription, "You should call `create_subscription` at first."

        batch_size = self.pull_sub.batch_size
        timeout = self.pull_sub.timeout

        while self.running:  # pragma: no branch
            deadline = monotonic() + timeout if timeout is not None else None
            messages: list[Msg] = []
            remaining = None if deadline is None else deadline - monotonic()

            # nats-py may return a partial batch before timeout; keep fetching.
            # See https://github.com/nats-io/nats.py/issues/1034.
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
                        priority=self.pull_sub.priority,
                    )
                except TimeoutError:
                    break
                except (ConnectionClosedError, ServiceUnavailableError):
                    # Unprocessed messages stay unacknowledged for server redelivery.
                    messages.clear()
                    break

                remaining = None if deadline is None else deadline - monotonic()

            if messages and self.running:
                await self.consume_dispatcher.dispatch(messages)
