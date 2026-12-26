import asyncio
from unittest.mock import MagicMock

import anyio
import pytest

from faststream.redis import RedisStreamMessage, StreamSub
from tests.brokers.redis.stream_claim import make_pending

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestDeliveryCount(RedisClusterTestcaseConfig):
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
