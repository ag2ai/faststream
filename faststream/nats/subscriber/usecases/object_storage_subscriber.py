from collections.abc import AsyncIterator, Iterable
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Optional, cast

import anyio
from nats.errors import TimeoutError
from nats.js.api import ObjectInfo
from typing_extensions import override

from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    LoopBasedConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import weak_method
from faststream._internal.endpoint.utils import process_msg
from faststream.nats.parser import (
    ObjParser,
)
from faststream.nats.subscriber.adapters import (
    UnsubscribeAdapter,
)

from .basic import LogicSubscriber

if TYPE_CHECKING:
    from nats.js.object_store import ObjectStore

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage
    from faststream.nats.message import NatsObjMessage
    from faststream.nats.schemas import ObjWatch
    from faststream.nats.subscriber.config import NatsSubscriberConfig


OBJECT_STORAGE_CONTEXT_KEY = "__object_storage"


class ObjStoreWatchSubscriber(
    LogicSubscriber[ObjectInfo],
):
    __slots__ = ("bucket", "obj_watch")

    subscription: Optional["UnsubscribeAdapter[ObjectStore.ObjectWatcher]"]
    _fetch_sub: UnsubscribeAdapter["ObjectStore.ObjectWatcher"] | None
    consume_manager: LoopBasedConsumeManager[ObjectInfo]

    def __init__(
        self,
        config: "NatsSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ObjectInfo]",
        *,
        obj_watch: "ObjWatch",
    ) -> None:
        parser = ObjParser(pattern="")
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)

        self.obj_watch = obj_watch

    @override
    async def get_one(self, *, timeout: float = 5) -> Optional["NatsObjMessage"]:
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        if not self._fetch_sub:
            self.bucket = await self._outer_config.os_declarer.create_object_store(
                bucket=self.subject.template,
                declare=self.obj_watch.declare,
            )

            obj_watch = await self.bucket.watch(
                ignore_deletes=self.obj_watch.ignore_deletes,
                include_history=self.obj_watch.include_history,
                meta_only=self.obj_watch.meta_only,
            )
            fetch_sub = self._fetch_sub = UnsubscribeAdapter["ObjectStore.ObjectWatcher"](
                obj_watch
            )
        else:
            fetch_sub = self._fetch_sub

        msg = None
        sleep_interval = timeout / 10
        with anyio.move_on_after(timeout):
            while (  # ruff: ignore[async-busy-wait]
                msg := await fetch_sub.obj.updates(timeout)  # type: ignore[no-untyped-call]
            ) is None:
                await anyio.sleep(sleep_interval)

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        return cast(
            "NatsObjMessage",
            await process_msg(
                msg=msg,
                middlewares=(m(msg, context=context) for m in self._broker_middlewares),
                parser=async_parser,
                decoder=async_decoder,
            ),
        )

    @override
    async def __aiter__(self) -> AsyncIterator["NatsObjMessage"]:
        assert not self.calls, (
            "You can't use iterator if subscriber has registered handlers."
        )

        if not self._fetch_sub:
            self.bucket = await self._outer_config.os_declarer.create_object_store(
                bucket=self.subject.template,
                declare=self.obj_watch.declare,
            )

            obj_watch = await self.bucket.watch(
                ignore_deletes=self.obj_watch.ignore_deletes,
                include_history=self.obj_watch.include_history,
                meta_only=self.obj_watch.meta_only,
            )
            fetch_sub = self._fetch_sub = UnsubscribeAdapter["ObjectStore.ObjectWatcher"](
                obj_watch
            )
        else:
            fetch_sub = self._fetch_sub

        timeout = 5
        sleep_interval = timeout / 10

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        while True:
            msg = None
            with anyio.move_on_after(timeout):
                while (  # ruff: ignore[async-busy-wait]
                    msg := await fetch_sub.obj.updates(timeout)  # type: ignore[no-untyped-call]
                ) is None:
                    await anyio.sleep(sleep_interval)

            if msg is None:
                continue

            yield cast(
                "NatsObjMessage",
                await process_msg(
                    msg=msg,
                    middlewares=(
                        m(msg, context=context) for m in self._broker_middlewares
                    ),
                    parser=async_parser,
                    decoder=async_decoder,
                ),
            )

    @override
    async def _create_subscription(self) -> None:
        if self.subscription:
            return

        self.bucket = await self._outer_config.os_declarer.create_object_store(
            bucket=self.subject.template,
            declare=self.obj_watch.declare,
        )
        obj_watch_conn = await self.bucket.watch(
            ignore_deletes=self.obj_watch.ignore_deletes,
            include_history=self.obj_watch.include_history,
            meta_only=self.obj_watch.meta_only,
        )
        self.subscription = UnsubscribeAdapter["ObjectStore.ObjectWatcher"](
            obj_watch_conn
        )

    async def _fetch_for_consume(self) -> tuple["ObjectInfo"] | None:
        assert self.subscription
        with suppress(TimeoutError), self.consume_manager.shutdown_cancel_scope():
            if (
                msg := cast(
                    "ObjectInfo | None",
                    await self.subscription.obj.updates(self.obj_watch.timeout),  # type: ignore[no-untyped-call]
                )
            ) is not None:
                return (msg,)
        return None

    async def _consume_dispatch_with_context(self, msg: "ObjectInfo") -> None:
        with self._outer_config.context.scope(OBJECT_STORAGE_CONTEXT_KEY, self.bucket):
            await self.consume_dispatcher.dispatch(msg)

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return LoopBasedConsumeManager(
            fetch_funcs=(weak_method(self._fetch_for_consume),),
            consume_func=weak_method(self._consume_dispatch_with_context),
            tasks_supervisor=self.tasks_supervisor,
        )

    @override
    def _make_response_publisher(
        self,
        message: "StreamMessage[ObjectInfo]",
    ) -> Iterable["PublisherProto"]:
        """Create Publisher objects to use it as one of `publishers` in `self.consume` scope.

        Args:
            message: Message requiring reply
        """
        return ()

    def get_log_context(
        self,
        message: Optional["StreamMessage[ObjectInfo]"],
    ) -> dict[str, str]:
        """Log context factory using in `self.consume` scope.

        Args:
            message: Message which we are building context for
        """
        return self.build_log_context(
            message=message,
            subject=self.subject.template,
        )
