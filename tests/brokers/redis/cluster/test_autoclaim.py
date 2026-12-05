import asyncio
from unittest.mock import MagicMock, call, patch

import anyio
import pytest

from faststream.exceptions import NackMessage
from faststream.redis import RedisClusterBroker, StreamSub
from tests.brokers.redis.stream_claim import make_pending

from .basic import RedisClusterTestcaseConfig, assert_tasks_completed


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestAutoClaim(RedisClusterTestcaseConfig):
    async def publish_and_wait_for_reclaim(
        self, broker: RedisClusterBroker, queue: str, done: asyncio.Event
    ) -> None:
        async with broker:
            client = await broker.connect()
            with patch.object(client, "xautoclaim", wraps=client.xautoclaim) as claim:
                await broker.start()
                await broker.publish("one", stream=queue)
                done_tasks, pending_tasks = await asyncio.wait(
                    (
                        asyncio.create_task(broker.publish("two", stream=queue)),
                        asyncio.create_task(done.wait()),
                    ),
                    timeout=self.timeout,
                )
                await assert_tasks_completed(done_tasks, pending_tasks)
        assert claim.called

    async def test_handler_reclaims_nacked_messages(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, group="workers", consumer="first"))
        async def first(body: str) -> None:
            mock(body)
            raise NackMessage

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=50)
        )
        async def retry(body: str) -> None:
            mock2(body)
            if mock2.call_count == 2:
                event.set()

        await self.publish_and_wait_for_reclaim(broker, queue, event)

        assert mock.call_args_list == [call("one"), call("two")]
        assert mock2.call_args_list == [call("one"), call("two")]

    async def test_batch_handler_reclaims_nacked_messages(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, group="workers", consumer="first"))
        async def first(body: str) -> None:
            mock(body)
            raise NackMessage

        @broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer="retry", min_idle_time=50, batch=True
            )
        )
        async def retry(body: list[str]) -> None:
            mock2(body)
            if mock2.call_count == 2:
                event.set()

        await self.publish_and_wait_for_reclaim(broker, queue, event)

        assert mock.call_args_list == [call("one"), call("two")]
        assert mock2.call_args_list == [call(["one"]), call(["two"])]

    async def test_get_one_cursor_wraps_over_pending_entries(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with broker:
            await make_pending(broker, queue, "workers", ("one", "two", "three"))
            await broker.publish("unread", stream=queue)
            await broker.start()

            with anyio.fail_after(self.timeout):
                for _ in range(4):
                    message = await subscriber.get_one()
                    assert message is not None
                    mock(await message.decode())

        assert mock.call_args_list == [
            call("one"),
            call("two"),
            call("three"),
            call("one"),
        ]

    async def test_iterator_cursor_wraps_over_pending_entries(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with broker:
            await make_pending(broker, queue, "workers", ("one", "two", "three"))
            await broker.publish("unread", stream=queue)
            await broker.start()

            iterator = aiter(subscriber)
            with anyio.fail_after(self.timeout):
                for _ in range(4):
                    message = await anext(iterator)
                    mock(await message.decode())

        assert mock.call_args_list == [
            call("one"),
            call("two"),
            call("three"),
            call("one"),
        ]

    async def test_get_one_without_pending_entries(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with broker:
            await broker.start()
            await broker.publish("unread", stream=queue)
            assert await subscriber.get_one(timeout=self.timeout) is None

    async def test_get_one_skips_deleted_pending_entry(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with broker:
            await broker.start()
            client = await broker.connect()
            message_id = await broker.publish("deleted", stream=queue)
            await client.xreadgroup("workers", "first", {queue: ">"}, count=1)
            await client.xdel(queue, message_id)

            await broker.publish("unread", stream=queue)
            assert await subscriber.get_one(timeout=self.timeout) is None
