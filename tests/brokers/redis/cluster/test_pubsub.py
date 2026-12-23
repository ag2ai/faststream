import asyncio
from unittest.mock import MagicMock, call

import anyio
import pytest

from faststream.exceptions import StopConsume
from faststream.redis import RedisMessage

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestPubSub(RedisClusterTestcaseConfig):
    async def test_fanout(self, queue: str, mock: MagicMock, mock2: MagicMock) -> None:
        broker = self.get_broker()
        router = self.get_router()
        first_received = anyio.Event()
        second_received = anyio.Event()

        @broker.subscriber(queue)
        async def first(body: str) -> None:
            mock(body)
            first_received.set()

        @router.subscriber(queue)
        async def second(body: str) -> None:
            mock2(body)
            second_received.set()

        broker.include_router(router)
        async with broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("shared", queue)
                await first_received.wait()
                await second_received.wait()

        mock.assert_called_once_with("shared")
        mock2.assert_called_once_with("shared")

    async def test_get_one_timeout(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(queue)
        async with self.patch_broker(broker):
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

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish(
                    "hello",
                    queue,
                    headers={"custom": "value"},
                    correlation_id="cid",
                    reply_to=f"{queue}.reply",
                )
                await event.wait()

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

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("first", queue)
                await event.wait()
            with anyio.fail_after(self.timeout):
                while sub.running:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(0.01)

            await sub.stop()
            await broker.publish("while stopped", queue)
            await sub.start()
            event.clear()
            with anyio.fail_after(self.timeout):
                await broker.publish("second", queue)
                await event.wait()

        assert mock.call_args_list == [call("first"), call("second")]
