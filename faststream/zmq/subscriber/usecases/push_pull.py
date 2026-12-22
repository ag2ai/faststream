import asyncio
from typing import TYPE_CHECKING, Any

from typing_extensions import override

from faststream.zmq.message import ZMQRawMessage

from .basic import ZMQSubscriber

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig


class PushPullSubscriber(ZMQSubscriber):
    __slots__ = ("_pending_pull", "_pull_started")

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        super().__init__(config, specification, calls)
        self._pending_pull: ZMQRawMessage | None = None
        self._pull_started: asyncio.Event

    @override
    def _open_receiver(self) -> None:
        if self._socket is None:
            self._pull_started = asyncio.Event()
        super()._open_receiver()

    @override
    async def _deliver(self, frames: list[bytes]) -> None:
        if not self.running:
            return
        raw = ZMQRawMessage(frames=frames, topic=self.topic, socket=self._socket)
        self._pending_pull = raw
        self._pull_started.clear()
        await self._dispatch(raw)
        if self._pending_pull is raw:
            await self._pull_started.wait()

    @override
    async def consume(self, msg: ZMQRawMessage) -> Any:
        if self._pending_pull is msg:
            self._pending_pull = None
            self._pull_started.set()
        return await super().consume(msg)

    @override
    async def _stop_receiving(self) -> None:
        await super()._stop_receiving()
        connection = self._outer_config._connection
        if connection is not None and self._pending_pull is not None:
            connection.return_pending(self.destination, self._pending_pull.frames)
            self._pending_pull = None
            self._pull_started.set()
            if self._delivery is not None:
                self._delivery.cancel()
