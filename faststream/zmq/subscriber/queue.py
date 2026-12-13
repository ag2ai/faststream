import asyncio

from faststream.zmq.message import ZMQRawMessage


class ManualQueue:
    __slots__ = ("_queue", "closed", "limit")

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.closed = False
        self._queue: asyncio.Queue[ZMQRawMessage | None] = asyncio.Queue()

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._queue.put_nowait(None)

    async def receive(self) -> ZMQRawMessage | None:
        if self.closed:
            return None
        raw = await self._queue.get()
        if raw is None:
            self._queue.put_nowait(None)
        return raw

    def deliver(self, raw: ZMQRawMessage) -> None:
        if not self.closed and (not self.limit or self._queue.qsize() < self.limit):
            self._queue.put_nowait(raw)
