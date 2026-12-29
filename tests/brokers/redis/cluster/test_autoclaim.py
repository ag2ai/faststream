import asyncio
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, call, patch

import anyio
import pytest
import pytest_asyncio

from faststream.exceptions import NackMessage
from faststream.redis import StreamSub
from tests.brokers.redis.stream_claim import make_pending

from .basic import RedisClusterTestcaseConfig

if TYPE_CHECKING:
    from faststream.redis.subscriber.usecases import StreamSubscriber
    from faststream.redis.subscriber.usecases.basic import LogicSubscriber


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestAutoClaim(RedisClusterTestcaseConfig):
    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, ["one", "two"], id="single"),
            pytest.param(True, [["one"], ["two"]], id="batch"),
        ),
    )
    async def test_handler_reclaims_nacked_messages(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
        batch: bool,
        expected: list[str] | list[list[str]],
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, group="workers", consumer="first"))
        async def first(body: str) -> None:
            mock(body)
            raise NackMessage

        sub: LogicSubscriber[Any, Any] = broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer="retry", min_idle_time=50, batch=batch
            )
        )

        @sub
        async def retry(body: str | list[str]) -> None:
            mock2(body)
            if mock2.call_count == 2:
                event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            with patch.object(client, "xautoclaim", wraps=client.xautoclaim) as claim:
                await broker.start()
                with anyio.fail_after(self.timeout):
                    await broker.publish("one", stream=queue)
                    await broker.publish("two", stream=queue)
                    await event.wait()

        assert claim.called
        assert mock.call_args_list == [call("one"), call("two")]
        assert mock2.call_args_list == [call(body) for body in expected]

    async def test_get_one_cursor_wraps_over_pending_entries(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with self.patch_broker(broker):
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

        async with self.patch_broker(broker):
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

    @pytest_asyncio.fixture()
    async def subscriber_with_idle_entry(
        self, queue: str
    ) -> AsyncIterator["StreamSubscriber"]:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer="retry", min_idle_time=60000
            )
        )

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            await broker.publish("recent", stream=queue)
            idle_id = await broker.publish("idle", stream=queue)
            await client.xreadgroup("workers", "first", {queue: ">"}, count=2)
            # Set the delivery age on Redis so only the second entry can be claimed.
            await client.xclaim(queue, "workers", "first", 0, [idle_id], idle=120000)  # type: ignore[no-untyped-call]
            await broker.publish("unread", stream=queue)

            yield subscriber

    async def test_get_one_reclaims_only_idle_entries(
        self, subscriber_with_idle_entry: "StreamSubscriber"
    ) -> None:
        message = await subscriber_with_idle_entry.get_one(timeout=self.timeout)
        assert message is not None
        assert await message.decode() == "idle"

    async def test_iterator_reclaims_only_idle_entries(
        self, subscriber_with_idle_entry: "StreamSubscriber"
    ) -> None:
        with anyio.fail_after(self.timeout):
            message = await anext(aiter(subscriber_with_idle_entry))
        assert await message.decode() == "idle"

    async def test_get_one_without_pending_entries(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("unread", stream=queue)
            assert await subscriber.get_one(timeout=self.timeout) is None

    async def test_get_one_skips_deleted_pending_entry(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="retry", min_idle_time=0)
        )

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            message_id = await broker.publish("deleted", stream=queue)
            await client.xreadgroup("workers", "first", {queue: ">"}, count=1)
            await client.xdel(queue, message_id)

            await broker.publish("unread", stream=queue)
            assert await subscriber.get_one(timeout=self.timeout) is None
