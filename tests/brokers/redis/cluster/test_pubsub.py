import asyncio
from unittest.mock import MagicMock, call

import anyio
import pytest

from faststream.exceptions import StopConsume
from faststream.redis import RedisMessage

from .basic import RedisClusterTestcaseConfig, assert_tasks_completed


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestPubSub(RedisClusterTestcaseConfig):
    async def test_fanout(self, queue: str) -> None:
        broker = self.get_broker()
        first = broker.subscriber(queue)
        second = broker.subscriber(queue)

        async with broker:
            await broker.start()
            await broker.publish("shared", queue)

            first_message = await first.get_one(timeout=self.timeout)
            assert first_message is not None
            assert await first_message.decode() == "shared"

            second_message = await second.get_one(timeout=self.timeout)
            assert second_message is not None
            assert await second_message.decode() == "shared"

    async def test_get_one_timeout(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(queue)
        async with broker:
            await broker.start()
            assert await subscriber.get_one(timeout=0.1) is None

    async def test_headers(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue)
        async def handler(body: str, message: RedisMessage) -> None:
            mock(
                body, message.headers["custom"], message.correlation_id, message.reply_to
            )
            event.set()

        async with broker:
            await broker.start()
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(
                        broker.publish(
                            "hello",
                            queue,
                            headers={"custom": "value"},
                            correlation_id="cid",
                            reply_to=f"{queue}.reply",
                        )
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)

        mock.assert_called_once_with("hello", "value", "cid", f"{queue}.reply")

    async def test_stop_consume_and_restart(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(queue)

        @sub
        async def handler(body: str) -> None:
            mock(body)
            event.set()
            raise StopConsume

        async with broker:
            await broker.start()
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(broker.publish("first", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)
            with anyio.fail_after(self.timeout):
                while sub.running:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(0.01)

            await sub.stop()
            await broker.publish("while stopped", queue)
            await sub.start()
            event.clear()
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(broker.publish("second", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)

        assert mock.call_args_list == [call("first"), call("second")]
