import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, call

import anyio
import pytest
from dirty_equals import IsPartialDict
from pydantic import BaseModel
from redis.asyncio import RedisCluster
from redis.exceptions import ResponseError

from faststream import AckPolicy, BaseMiddleware
from faststream.redis import (
    ListSub,
    PubSub,
    RedisMessage,
    RedisStreamMessage,
    StreamSub,
)
from tests.brokers.base.consume import BrokerRealConsumeTestcase

from .basic import RedisClusterTestcaseConfig
from .settings import SettingsCluster

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from faststream.message import StreamMessage
    from faststream.redis import RedisClusterBroker
    from faststream.redis.subscriber.usecases.basic import LogicSubscriber


class Item(BaseModel):
    name: str


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestConsume(RedisClusterTestcaseConfig, BrokerRealConsumeTestcase):
    async def test_native_publish(
        self, queue: str, settings: SettingsCluster, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        async def handler(body: bytes) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert isinstance(client, RedisCluster)
            node = (await client.initialize()).get_node(
                host=settings.host, port=settings.port
            )
            assert node is not None
            with anyio.fail_after(self.timeout):
                await node.execute_command("PUBLISH", queue, b"hello")
                await event.wait()
        mock.assert_called_once_with(b"hello")

    @pytest.mark.parametrize(
        "use_glob",
        (pytest.param(True, id="glob"), pytest.param(False, id="path")),
    )
    async def test_pattern_subscription(
        self, queue: str, mock: MagicMock, event: asyncio.Event, use_glob: bool
    ) -> None:
        broker = self.get_broker()
        channel = PubSub(f"{queue}.*", pattern=True) if use_glob else f"{queue}.{{name}}"

        @broker.subscriber(channel)
        async def handler(body: str) -> None:
            mock(body)
            if mock.call_count == 2:
                event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("one", channel=f"{queue}.first")
                await broker.publish("two", channel=f"{queue}.second")
                await event.wait()

        # The cluster can propagate publishes on different channels in either order.
        assert sorted(mock.call_args_list) == [call("one"), call("two")]

    async def test_concurrent_channel_workers(
        self,
        queue: str,
        event: asyncio.Event,
        event2: asyncio.Event,
        event3: asyncio.Event,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(channel=queue, max_workers=2)

        async with self._concurrent_workers(broker, sub, event, event2, event3):
            for i in range(5):
                await broker.publish(i, channel=queue)

    async def test_concurrent_list_workers(
        self,
        queue: str,
        event: asyncio.Event,
        event2: asyncio.Event,
        event3: asyncio.Event,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=ListSub(queue), max_workers=2)

        async with self._concurrent_workers(broker, sub, event, event2, event3):
            for i in range(5):
                await broker.publish(i, list=queue)

    async def test_concurrent_stream_workers(
        self,
        queue: str,
        event: asyncio.Event,
        event2: asyncio.Event,
        event3: asyncio.Event,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, last_id="0"), max_workers=2)

        async with self._concurrent_workers(broker, sub, event, event2, event3):
            for i in range(5):
                await broker.publish(i, stream=queue)

    @asynccontextmanager
    async def _concurrent_workers(
        self,
        broker: "RedisClusterBroker",
        sub: "LogicSubscriber[Any, Any]",
        both_started: asyncio.Event,
        release: asyncio.Event,
        completed: asyncio.Event,
    ) -> "AsyncGenerator[None, None]":
        active = peak = 0
        received: list[int] = []

        @sub
        async def handler(body: int) -> None:
            nonlocal active, peak
            active += 1
            peak = max(active, peak)
            if active == 2:
                both_started.set()
            await release.wait()
            active -= 1
            received.append(body)
            if len(received) == 5:
                completed.set()

        async with self.patch_broker(broker):
            await broker.start()
            try:
                yield
                await asyncio.wait_for(both_started.wait(), self.timeout)
            finally:
                release.set()
            await asyncio.wait_for(completed.wait(), self.timeout)

        assert (peak, sorted(received)) == (2, list(range(5)))

    async def test_stopping_channel_finishes_only_active_handlers(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(channel=queue, max_workers=2)
        busy, release = event, event2

        @sub
        async def handler(body: int) -> None:
            mock(body)
            if mock.call_count == 2:
                busy.set()
            await release.wait()
            mock2(body)

        async with self.patch_broker(broker):
            await broker.start()
            try:
                with anyio.fail_after(self.timeout):
                    await broker.publish(0, queue)
                    await broker.publish(1, queue)
                    await busy.wait()
                await broker.publish(2, queue)
                await broker.publish(3, queue)
                await broker.publish(4, queue)
                await sub.stop(blocking=False)
                with anyio.fail_after(self.timeout):
                    while sub.running:  # ruff: ignore[async-busy-wait]
                        await anyio.sleep(0.01)
            finally:
                release.set()
            await sub.stop()

        assert sorted(mock.call_args_list) == [call(0), call(1)]
        assert sorted(mock2.call_args_list) == [call(0), call(1)]


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestConsumeList(RedisClusterTestcaseConfig):
    async def test_fifo(self, queue: str, mock: MagicMock, event: asyncio.Event) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=queue)
        async def handler(body: str) -> None:
            mock(body)
            if mock.call_count == 2:
                event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("first", list=queue)
                await broker.publish("second", list=queue)
                await event.wait()

        assert mock.call_args_list == [call("first"), call("second")]

    async def test_stop_drains_popped_messages(
        self, queue: str, mock: MagicMock, event: asyncio.Event, event2: asyncio.Event
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=queue, max_workers=2)
        both_started, release = event, event2

        @sub
        async def handler(body: str) -> None:
            mock(body)
            if mock.call_count == 2:
                both_started.set()
            await release.wait()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            await broker.publish_batch("first", "second", "queued", list=queue)
            try:
                with anyio.fail_after(self.timeout):
                    await both_started.wait()
                    # The third entry must have left Redis before shutdown starts.
                    while await client.llen(queue):  # ruff: ignore[async-busy-wait]
                        await anyio.sleep(0.01)
                await sub.stop(blocking=False)
            finally:
                release.set()
            await sub.stop()

        assert mock.call_args_list == [call("first"), call("second"), call("queued")]

    async def test_get_one_preserves_empty_entry(self, queue: str) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=queue)

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            await client.rpush(queue, b"", b"payload")
            first = await sub.get_one(timeout=self.timeout)
            assert first is not None
            second = await sub.get_one(timeout=self.timeout)
            assert second is not None
            assert (first.body, second.body, await client.llen(queue)) == (
                b"",
                b"payload",
                0,
            )

    async def test_iterator_preserves_empty_entry(self, queue: str) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=queue)

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            await client.rpush(queue, b"", b"payload")
            iterator = aiter(sub)
            with anyio.fail_after(self.timeout):
                first = await anext(iterator)
                second = await anext(iterator)
            assert (first.body, second.body, await client.llen(queue)) == (
                b"",
                b"payload",
                0,
            )

    async def test_native_message(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=queue)
        async def handler(body: bytes) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.rpush(queue, "hello")
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with(b"hello")

    async def test_native_batch(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def handler(body: list[Any]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.rpush(queue, "hello", "42")
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with(["hello", 42])

    async def test_consume_list_batch(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def handler(body: list[Any]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish_batch(1, "hi", list=queue)
                await event.wait()

        mock.assert_called_once_with([1, "hi"])

    async def test_typed_batch_with_one_item(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        item = Item(name="first")

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def handler(body: list[Item], message: RedisMessage) -> None:
            mock(body, message.headers, message.batch_headers)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish(
                item, list=queue, headers={"custom": "value"}, correlation_id="batch"
            )
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        metadata = IsPartialDict({"custom": "value", "correlation_id": "batch"})
        mock.assert_called_once_with([item], metadata, [metadata])

    async def test_typed_batch_with_two_items(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        items = [Item(name="first"), Item(name="second")]

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def handler(body: list[Item], message: RedisMessage) -> None:
            mock(body, message.headers, message.batch_headers)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish_batch(
                *items, list=queue, headers={"custom": "value"}, correlation_id="batch"
            )
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        metadata = IsPartialDict({"custom": "value", "correlation_id": "batch"})
        mock.assert_called_once_with(items, metadata, [metadata, metadata])

    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, ("first", "second"), id="single"),
            pytest.param(True, (["first"], ["second"]), id="batch"),
        ),
    )
    async def test_get_one_reads_in_order(
        self, queue: str, batch: bool, expected: tuple[Any, Any]
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=ListSub(queue, batch=batch))

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("first", list=queue)
            await broker.publish("second", list=queue)
            first = await sub.get_one(timeout=self.timeout)
            assert first is not None
            second = await sub.get_one(timeout=self.timeout)
            assert second is not None
            assert (await first.decode(), await second.decode()) == expected
            assert await sub.get_one(timeout=0.01) is None

    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, ("first", "second"), id="single"),
            pytest.param(True, (["first"], ["second"]), id="batch"),
        ),
    )
    async def test_iterator_reads_in_order(
        self, queue: str, batch: bool, expected: tuple[Any, Any]
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=ListSub(queue, batch=batch))

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("first", list=queue)
            await broker.publish("second", list=queue)
            iterator: AsyncIterator[StreamMessage[Any]] = aiter(sub)
            with anyio.fail_after(self.timeout):
                first = await anext(iterator)
                second = await anext(iterator)
            assert (await first.decode(), await second.decode()) == expected


@pytest.mark.redis_cluster()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestConsumeStream(RedisClusterTestcaseConfig):
    async def test_default_cursor_skips_existing_messages(self, queue: str) -> None:
        async with self.patch_broker(self.get_broker()) as broker:
            await broker.publish("before-subscribe", stream=queue)
            sub = broker.subscriber(stream=StreamSub(queue))
            await broker.start()
            assert await sub.get_one(timeout=0.1) is None

    @pytest.mark.parametrize(
        ("batch", "polling_interval", "expected"),
        (
            pytest.param(False, 10, "hello", id="single"),
            pytest.param(True, 10, ["hello"], id="batch"),
            pytest.param(False, 100000, "hello", id="long-poll"),
        ),
    )
    async def test_consume_stream(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        batch: bool,
        polling_interval: int,
        expected: str | list[str],
    ) -> None:
        broker = self.get_broker()

        sub: LogicSubscriber[Any, Any] = broker.subscriber(
            stream=StreamSub(
                queue, batch=batch, polling_interval=polling_interval, last_id="0"
            )
        )

        @sub
        async def handler(body: str | list[str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
        mock.assert_called_once_with(expected)

    async def test_native_message(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, last_id="0"))
        async def handler(body: dict[str, str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.xadd(queue, {"message": "hello"})
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with({"message": "hello"})

    async def test_native_batch(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, batch=True, last_id="0"))
        async def handler(body: list[dict[str, str]]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.xadd(queue, {"message": "hello"})
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with([{"message": "hello"}])

    @pytest.mark.parametrize(
        "names",
        (
            pytest.param(["first"], id="one-item"),
            pytest.param(["first", "second"], id="two-items"),
        ),
    )
    async def test_typed_batch_with_headers(
        self, queue: str, mock: MagicMock, event: asyncio.Event, names: list[str]
    ) -> None:
        broker = self.get_broker(apply_types=True)
        items = [Item(name=name) for name in names]

        @broker.subscriber(stream=StreamSub(queue, batch=True, last_id="0"))
        async def handler(body: list[Item], message: RedisMessage) -> None:
            mock(body, message.headers, message.batch_headers)
            event.set()

        async with self.patch_broker(broker):
            for item in items:
                await broker.publish(
                    item,
                    stream=queue,
                    headers={"custom": "value"},
                    correlation_id="batch",
                )
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        metadata = IsPartialDict({"custom": "value", "correlation_id": "batch"})
        mock.assert_called_once_with(items, metadata, [metadata] * len(items))

    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, ("first", "second"), id="single"),
            pytest.param(True, (["first"], ["second"]), id="batch"),
        ),
    )
    async def test_get_one_reads_in_order(
        self, queue: str, batch: bool, expected: tuple[Any, Any]
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, batch=batch, last_id="0"))

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("first", stream=queue)
            await broker.publish("second", stream=queue)
            first = await sub.get_one(timeout=self.timeout)
            assert first is not None
            second = await sub.get_one(timeout=self.timeout)
            assert second is not None
            assert (await first.decode(), await second.decode()) == expected
            assert await sub.get_one(timeout=0.01) is None

    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, ("first", "second"), id="single"),
            pytest.param(True, (["first"], ["second"]), id="batch"),
        ),
    )
    async def test_iterator_reads_in_order(
        self, queue: str, batch: bool, expected: tuple[Any, Any]
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, batch=batch, last_id="0"))

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("first", stream=queue)
            await broker.publish("second", stream=queue)
            iterator: AsyncIterator[StreamMessage[Any]] = aiter(sub)
            with anyio.fail_after(self.timeout):
                first = await anext(iterator)
                second = await anext(iterator)
            assert (await first.decode(), await second.decode()) == expected

    async def test_no_declare_requires_an_existing_stream(self, queue: str) -> None:
        broker = self.get_broker()
        broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", declare=False)
        )

        async with self.patch_broker(broker):
            with pytest.raises(ResponseError, match="key to exist"):
                await broker.start()
            client = await broker.connect()
            assert not await client.exists(queue)

    async def test_new_group_reads_from_start(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", last_id="0")
        )
        async def handler(body: str) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish("before-start", stream=queue)
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with("before-start")

    async def test_existing_group_reads_pending_entry(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", last_id="0")
        )
        async def handler(body: str) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish("before-start", stream=queue)
            client = await broker.connect()
            await client.xgroup_create(queue, "workers", id="0")
            await client.xreadgroup("workers", "reader", {queue: ">"})
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with("before-start")

    @pytest.mark.parametrize(
        ("no_ack", "expected_pending"),
        (pytest.param(False, 2, id="track-pending"), pytest.param(True, 0, id="no-ack")),
    )
    async def test_group_get_one_advances_cursor(
        self, queue: str, no_ack: bool, expected_pending: int
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", no_ack=no_ack)
        )

        async with self.patch_broker(broker):
            await broker.publish("before-group", stream=queue)
            await broker.start()
            await broker.publish("one", stream=queue)
            await broker.publish("two", stream=queue)
            first = await sub.get_one(timeout=self.timeout)
            assert first is not None
            second = await sub.get_one(timeout=self.timeout)
            assert second is not None
            client = await broker.connect()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert (await first.decode(), await second.decode(), pending["pending"]) == (
                "one",
                "two",
                expected_pending,
            )

    @pytest.mark.parametrize(
        ("no_ack", "expected_pending"),
        (pytest.param(False, 2, id="track-pending"), pytest.param(True, 0, id="no-ack")),
    )
    async def test_group_iterator_advances_cursor(
        self, queue: str, no_ack: bool, expected_pending: int
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", no_ack=no_ack)
        )

        async with self.patch_broker(broker):
            await broker.publish("before-group", stream=queue)
            await broker.start()
            await broker.publish("one", stream=queue)
            await broker.publish("two", stream=queue)
            iterator = aiter(sub)
            with anyio.fail_after(self.timeout):
                first = await anext(iterator)
                second = await anext(iterator)
            client = await broker.connect()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert (await first.decode(), await second.decode(), pending["pending"]) == (
                "one",
                "two",
                expected_pending,
            )

    @pytest.mark.parametrize(
        ("policy", "no_ack"),
        (
            pytest.param(AckPolicy.NACK_ON_ERROR, False, id="auto-ack"),
            pytest.param(AckPolicy.MANUAL, True, id="no-ack"),
        ),
    )
    async def test_successful_delivery_leaves_no_pending_entry(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        policy: AckPolicy,
        no_ack: bool,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", no_ack=no_ack),
            ack_policy=policy,
        )

        @sub
        async def handler(body: str) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert await client.exists(queue)
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
            await sub.stop()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert (pending["pending"], await client.xlen(queue)) == (0, 1)
        mock.assert_called_once_with("hello")

    async def test_nack_keeps_entry_pending(
        self, queue: str, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"),
            ack_policy=AckPolicy.NACK_ON_ERROR,
        )

        @sub
        async def handler(msg: RedisStreamMessage) -> None:
            await msg.nack()
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert await client.exists(queue)
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
            await sub.stop()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert (pending["pending"], await client.xlen(queue)) == (1, 1)

    @pytest.mark.parametrize(
        ("policy", "expected_pending"),
        (
            pytest.param(AckPolicy.NACK_ON_ERROR, 0, id="delete-auto-ack"),
            pytest.param(AckPolicy.MANUAL, 1, id="delete-pending"),
        ),
    )
    async def test_delete_stream_entry(
        self, queue: str, event: asyncio.Event, policy: AckPolicy, expected_pending: int
    ) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"), ack_policy=policy
        )

        @sub
        async def handler(msg: RedisStreamMessage) -> None:
            await msg.delete()
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert await client.exists(queue)
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
            await sub.stop()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert (pending["pending"], await client.xlen(queue)) == (expected_pending, 0)

    async def test_ack_first_on_middleware_error(
        self, queue: str, event: asyncio.Event
    ) -> None:
        class FailingMiddleware(BaseMiddleware):
            async def on_receive(self) -> None:
                event.set()
                raise ValueError

        broker = self.get_broker()
        broker.add_middleware(FailingMiddleware)
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"),
            ack_policy=AckPolicy.ACK_FIRST,
        )

        @sub
        async def handler(body: str) -> None: ...

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
            await sub.stop()
            client = await broker.connect()
            pending = await client.xpending(queue, "workers")  # type: ignore[no-untyped-call]
            assert pending["pending"] == 0

    async def test_ack_with_deprecated_arguments(self, queue: str) -> None:
        broker = self.get_broker()
        legacy_client = MagicMock(xack=AsyncMock())

        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"),
            ack_policy=AckPolicy.MANUAL,
        )
        async with self.patch_broker(broker):
            await broker.start()
            message_id = await broker.publish("hello", stream=queue)
            msg = await sub.get_one(timeout=self.timeout)
            assert msg is not None
            with pytest.warns(DeprecationWarning, match=r"will be removed in 1\.0\.0"):
                await msg.ack(legacy_client, "legacy-group")
        legacy_client.xack.assert_awaited_once_with(queue, "legacy-group", message_id)

    async def test_deleted_group_stops_subscriber(
        self,
        queue: str,
        event: asyncio.Event,
        event2: asyncio.Event,
        mock: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("FASTSTREAM_SUPERVISOR_DISABLED", "0")
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader")
        )
        app = MagicMock()
        app.exit.side_effect = event2.set

        @sub
        async def handler(body: str) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            broker.context.set_global("app", app)
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()
            client = await broker.connect()
            await client.delete(queue)
            await asyncio.wait_for(event2.wait(), self.timeout)
            with anyio.fail_after(self.timeout):
                while sub.running:  # ruff: ignore[async-busy-wait]
                    await anyio.sleep(0.01)
            await broker.publish("after-group", stream=queue)

        mock.assert_called_once_with("hello")
        app.exit.assert_called_once()
