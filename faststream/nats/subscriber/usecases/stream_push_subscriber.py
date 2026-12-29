from contextlib import suppress
from typing import TYPE_CHECKING, Optional

from typing_extensions import override

from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    ManualCleanupConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import weak_method
from faststream.middlewares import AckPolicy

from .basic import drain_subscription
from .stream_basic import StreamSubscriber

if TYPE_CHECKING:
    from nats.js import JetStreamContext


class PushStreamSubscriber(StreamSubscriber):
    __slots__ = ()

    subscription: Optional["JetStreamContext.PushSubscription"]

    @override
    async def _create_subscription(self) -> None:
        """Create NATS subscription and start consume task."""
        if self.subscription:
            return

        extra_options = (
            {**self.extra_options, "manual_ack": False}
            if self.ack_policy is AckPolicy.ACK_FIRST
            else self.extra_options
        )

        self.subscription = await self.jetstream.subscribe(
            subject=self.subject.broker_address,
            queue=self.queue,
            cb=self.consume_dispatcher.dispatch,
            config=self.config,
            **extra_options,
        )

    async def _drain(self) -> None:
        if (sub := self.subscription) is not None:
            try:
                with suppress(Exception):
                    await drain_subscription(sub)
                    self.subscription = None
            finally:
                # following manually fixes https://github.com/nats-io/nats.py/issues/1144
                if jsi := getattr(getattr(sub, "_sub", None), "_jsi", None):
                    if jsi._hbtask:
                        jsi._hbtask.cancel()
                    if jsi._fctask:
                        jsi._fctask.cancel()

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return ManualCleanupConsumeManager(weak_method(self._drain))
