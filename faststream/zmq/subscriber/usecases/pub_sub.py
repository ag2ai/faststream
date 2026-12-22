from contextlib import AbstractContextManager, nullcontext
from typing import TYPE_CHECKING, Any

import zmq
from typing_extensions import override

from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.subscriber.queue import ManualQueue

from .basic import ZMQSubscriber

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.zmq.runtime import ZMQConnection
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig


class PubSubSubscriber(ZMQSubscriber):
    __slots__ = ("_queue",)

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        super().__init__(config, specification, calls)
        self._queue: ManualQueue | None = None

    @override
    def _start_listener(self, connection: "ZMQConnection") -> None:
        if self.calls:
            self._close_queue()
        elif self._queue is None:
            assert self._socket is not None
            self._queue = ManualQueue(int(self._socket.getsockopt(zmq.RCVHWM)))
        connection.listen(self.destination, self._deliver)

    @override
    async def _deliver(self, frames: list[bytes]) -> None:
        if not self.running and self._queue is None:
            return
        raw = ZMQRawMessage(
            frames=frames,
            topic=frames[0].decode(errors="replace") if frames else self.topic,
            subscription=self.topic,
            socket=self._socket,
            has_topic_frame=True,
        )
        if self._queue is not None:
            self._queue.deliver(raw)
        else:
            await self._dispatch(raw)

    @override
    def _manual_read(self) -> AbstractContextManager[None]:
        return nullcontext()

    @override
    async def _receive(self) -> ZMQRawMessage | None:
        assert self._queue is not None
        return await self._queue.receive()

    def _close_queue(self) -> None:
        if self._queue is not None:
            self._queue.close()
            self._queue = None

    @override
    async def _close_transport(self) -> None:
        await super()._close_transport()
        self._close_queue()
