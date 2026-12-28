import asyncio
from typing import Any
from unittest.mock import MagicMock

import anyio

from faststream.redis import RedisStreamMessage, StreamSub
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.brokers.redis.base.stream_claim import make_pending


class RedisDeliveryCountTestcase(BaseTestcaseConfig[Any]):
    async def test_new_message_delivery_count_before_and_after_ack(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(stream=StreamSub(queue, group="workers", consumer="reader"))
        async def handler(message: RedisStreamMessage) -> None:
            before_ack = await message.get_delivery_count()
            await message.ack()
            mock(before_ack, await message.get_delivery_count())
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("new", stream=queue)
                await event.wait()

        mock.assert_called_once_with(1, 1)

    async def test_reclaimed_message_delivery_count_before_and_after_ack(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", min_idle_time=0)
        )
        async def handler(message: RedisStreamMessage) -> None:
            before_ack = await message.get_delivery_count()
            await message.ack()
            mock(before_ack, await message.get_delivery_count())
            event.set()

        async with self.patch_broker(broker):
            await make_pending(broker, queue, "workers")
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        mock.assert_called_once_with(2, 1)
