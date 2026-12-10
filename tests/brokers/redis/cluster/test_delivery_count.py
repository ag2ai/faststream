import asyncio
from unittest.mock import MagicMock

import pytest

from faststream.redis import RedisStreamMessage, StreamSub
from tests.brokers.redis.stream_claim import make_pending

from .basic import RedisClusterTestcaseConfig, assert_tasks_completed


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

        async with broker:
            await broker.start()
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(broker.publish("new", stream=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)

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

        async with broker:
            await make_pending(broker, queue, "workers")
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        mock.assert_called_once_with(2, 1)
