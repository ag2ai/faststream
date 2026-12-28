import asyncio
import warnings
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import anyio
import pytest
from dirty_equals import IsPartialDict
from pydantic import BaseModel
from redis.asyncio import RedisCluster
from redis.exceptions import ResponseError

from faststream import AckPolicy, BaseMiddleware
from faststream.message import StreamMessage
from faststream.redis import (
    ListSub,
    PubSub,
    RedisMessage,
    RedisStreamMessage,
    StreamSub,
)
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.brokers.base.consume import BrokerRealConsumeTestcase
from tests.tools import spy_decorator

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from redis.asyncio import Redis

    from faststream.redis import RedisBroker
    from faststream.redis.subscriber.usecases.basic import LogicSubscriber


async def wait_for_stream_reader(
    client: "Redis[bytes] | RedisCluster[bytes]", queue: str
) -> None:
    while True:
        if isinstance(client, RedisCluster):
            # CLIENT LIST is local to the node serving the stream.
            connections = await client.execute_command(
                "CLIENT LIST", target_nodes=client.get_node_from_key(queue)
            )
        else:
            connections = await client.client_list()
        if any(
            c["name"] == queue and c["cmd"] == "xread" and "b" in c["flags"]
            for c in connections
        ):
            return
        await anyio.sleep(0.01)


class Item(BaseModel):
    name: str


stream_cursor_cases = pytest.mark.parametrize(
    "last_id",
    (pytest.param(None, id="latest"), pytest.param("0", id="start")),
)


ordered_message_cases = pytest.mark.parametrize(
    ("batch", "expected"),
    (
        pytest.param(False, ("first", "second"), id="single"),
        pytest.param(True, (["first"], ["second"]), id="batch"),
    ),
)


class RedisConsumeTestcase(BrokerRealConsumeTestcase):
    async def test_native_publish(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        async def handler(body: bytes) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish(b"hello", queue)
            await asyncio.wait_for(event.wait(), self.timeout)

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
        sub = broker.subscriber(channel=PubSub(queue), max_workers=2)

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

    @stream_cursor_cases
    async def test_concurrent_stream_workers(
        self,
        queue: str,
        event: asyncio.Event,
        event2: asyncio.Event,
        event3: asyncio.Event,
        last_id: str | None,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, last_id=last_id), max_workers=2)

        async with self._concurrent_workers(broker, sub, event, event2, event3):
            for i in range(5):
                await broker.publish(i, stream=queue)

    @asynccontextmanager
    async def _concurrent_workers(
        self,
        broker: "RedisBroker",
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
                await sub.stop(blocking=False)
                with anyio.fail_after(self.timeout):
                    while sub.running:  # ruff: ignore[async-busy-wait]
                        await anyio.sleep(0.01)
                await broker.publish(2, queue)
                await broker.publish(3, queue)
                await broker.publish(4, queue)
            finally:
                release.set()
            await sub.stop()

        assert sorted(mock.call_args_list) == [call(0), call(1)]
        assert sorted(mock2.call_args_list) == [call(0), call(1)]


class RedisNativeConsumeTestcase(RedisConsumeTestcase):
    """The async Cluster client lacks PUBLISH on redis-py versions below 8."""

    async def test_consume_native(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(queue)
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            result = await client.publish(queue, "hello")
            await asyncio.wait_for(event.wait(), self.timeout)
            assert result == 1

        mock.assert_called_once_with(b"hello")


class RedisConsumeListTestcase(BaseTestcaseConfig[Any]):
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
        queued = asyncio.Event()
        extra_read = asyncio.Event()

        @sub
        async def handler(body: str) -> None:
            mock(body)
            if mock.call_count == 2:
                both_started.set()
            await release.wait()

        async with self.patch_broker(broker):
            client = await broker.connect()
            blpop = client.blpop

            async def read(*args: Any, **kwargs: Any) -> Any:
                if queued.is_set():
                    extra_read.set()
                item = await blpop(*args, **kwargs)
                if item is not None and both_started.is_set():
                    queued.set()
                return item

            await broker.publish_batch("first", "second", list=queue)
            with patch.object(client, "blpop", read):
                await broker.start()
                try:
                    with anyio.fail_after(self.timeout):
                        await both_started.wait()
                        await broker.publish_batch(
                            "queued", "fourth", "fifth", list=queue
                        )
                        await queued.wait()
                        # Dispatch must block after the third message, even if a poll timed out.
                        await anyio.wait_all_tasks_blocked()
                    await sub.stop(blocking=False)
                finally:
                    release.set()
            await sub.stop()
            assert not extra_read.is_set()
            assert await client.llen(queue) == 2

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
            if mock.call_count == 2:
                event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.rpush(queue, "before")
            await broker.start()
            await client.rpush(queue, "hello")
            await asyncio.wait_for(event.wait(), self.timeout)
        assert mock.call_args_list == [call(b"before"), call(b"hello")]

    @pytest.mark.slow()
    async def test_batch_headers_include_generated_correlation_id(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        loop = asyncio.get_running_loop()

        @broker.subscriber(list=ListSub(queue, batch=True, polling_interval=0.01))
        def subscriber(body: list[str], msg: RedisMessage) -> None:
            mock(msg.headers, msg.batch_headers)
            loop.call_soon_threadsafe(event.set)

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("", list=queue, headers={"custom": "1"})
            await asyncio.wait_for(event.wait(), self.timeout)

        headers, _ = mock.call_args.args
        assert headers["correlation_id"]
        mock.assert_called_once_with(
            IsPartialDict({"custom": "1"}),
            [IsPartialDict({"correlation_id": headers["correlation_id"]})],
        )

    async def test_native_batch(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True, polling_interval=0.01))
        async def handler(body: list[Any]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            await client.rpush(queue, "hello", "42")
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
            event.clear()
            await client.rpush(queue, 1, "hi")
            await asyncio.wait_for(event.wait(), self.timeout)
        assert mock.call_args_list == [call(["hello", 42]), call([1, "hi"])]

    @pytest.mark.slow()
    async def test_consume_list_batch_with_one(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True, polling_interval=0.01))
        async def handler(body: list[str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("hi", list=queue)
            await asyncio.wait_for(event.wait(), self.timeout)

        mock.assert_called_once_with(["hi"])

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
        assert isinstance(mock.call_args.args[0][0], Item)

    @pytest.mark.parametrize(
        "live",
        (pytest.param(False, id="backlog"), pytest.param(True, id="live")),
    )
    async def test_typed_batch_with_two_items(
        self, queue: str, mock: MagicMock, event: asyncio.Event, live: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        items = [Item(name="first"), Item(name="second")]

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def handler(body: list[Item], message: RedisMessage) -> None:
            mock(body, message.headers, message.batch_headers)
            event.set()

        async with self.patch_broker(broker):
            if live:
                await broker.start()
            await broker.publish_batch(
                *items, list=queue, headers={"custom": "value"}, correlation_id="batch"
            )
            if not live:
                await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        metadata = IsPartialDict({"custom": "value", "correlation_id": "batch"})
        mock.assert_called_once_with(items, metadata, [metadata, metadata])
        assert all(isinstance(item, Item) for item in mock.call_args.args[0])

    @pytest.mark.parametrize(
        ("batch", "expected"),
        (
            pytest.param(False, "later", id="single"),
            pytest.param(True, ["later"], id="batch"),
        ),
    )
    async def test_get_one_retries_after_empty_list(
        self, queue: str, batch: bool, expected: str | list[str]
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(list=ListSub(queue, batch=batch))

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            lpop = client.lpop

            async def publish_after_empty_read(*args: Any, **kwargs: Any) -> bytes | None:
                result: bytes | None = await lpop(*args, **kwargs)
                if result is None:
                    await broker.publish("later", list=queue)
                return result

            with patch.object(client, "lpop", publish_after_empty_read):
                message = await sub.get_one(timeout=self.timeout)

        assert message is not None
        assert await message.decode() == expected

    async def test_get_one_times_out_on_empty_list(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(list=queue)
        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                assert await sub.get_one(timeout=1e-24) is None

    @ordered_message_cases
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
            with anyio.fail_after(self.timeout):
                assert await sub.get_one(timeout=0.01) is None

    @ordered_message_cases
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


class RedisConsumeStreamTestcase(BaseTestcaseConfig[Any]):
    async def test_get_one_times_out_on_empty_stream(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(stream=queue)
        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                assert await sub.get_one(timeout=1e-24) is None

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
    @stream_cursor_cases
    async def test_consume_stream(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        batch: bool,
        polling_interval: int,
        expected: str | list[str],
        last_id: str | None,
    ) -> None:
        broker = self.get_broker()

        sub: LogicSubscriber[Any, Any] = broker.subscriber(
            stream=StreamSub(
                queue, last_id=last_id, batch=batch, polling_interval=polling_interval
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

    @pytest.mark.parametrize(
        "batch",
        (pytest.param(False, id="single"), pytest.param(True, id="batch")),
    )
    @pytest.mark.parametrize(
        "last_id",
        (pytest.param(None, id="live"), pytest.param("0", id="backlog")),
    )
    async def test_native_message(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        batch: bool,
        last_id: str | None,
    ) -> None:
        broker = self.get_broker()
        data = {"message": "hello"}

        @broker.subscriber(
            stream=StreamSub(queue, last_id=last_id, batch=batch, polling_interval=10)
        )
        async def handler(body: dict[str, str] | list[dict[str, str]]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            if last_id is None:
                await broker.start()
            await client.xadd(queue, data)
            if last_id is not None:
                await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with([data] if batch else data)

    @pytest.mark.slow()
    async def test_batch_headers_include_generated_correlation_id(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        loop = asyncio.get_running_loop()

        @broker.subscriber(stream=StreamSub(queue, batch=True, polling_interval=10))
        def subscriber(body: list[str], msg: RedisMessage) -> None:
            mock(msg.headers, msg.batch_headers)
            loop.call_soon_threadsafe(event.set)

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("", stream=queue, headers={"custom": "1"})
            await asyncio.wait_for(event.wait(), self.timeout)

        headers, _ = mock.call_args.args
        assert headers["correlation_id"]
        mock.assert_called_once_with(
            IsPartialDict({"custom": "1"}),
            [IsPartialDict({"correlation_id": headers["correlation_id"]})],
        )

    @pytest.mark.parametrize(
        ("names", "last_id"),
        (
            pytest.param(["first"], None, id="live"),
            pytest.param(["first"], "0", id="one-item"),
            pytest.param(["first", "second"], "0", id="two-items"),
        ),
    )
    async def test_typed_batch_with_headers(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        names: list[str],
        last_id: str | None,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        items = [Item(name=name) for name in names]

        @broker.subscriber(
            stream=StreamSub(queue, batch=True, last_id=last_id, polling_interval=10)
        )
        async def handler(body: list[Item], message: RedisMessage) -> None:
            mock(body, message.headers, message.batch_headers)
            event.set()

        async with self.patch_broker(broker):
            if last_id is None:
                await broker.start()
            for item in items:
                await broker.publish(
                    item,
                    stream=queue,
                    headers={"custom": "value"},
                    correlation_id="batch",
                )
            if last_id is not None:
                await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        metadata = IsPartialDict({"custom": "value", "correlation_id": "batch"})
        mock.assert_called_once_with(items, metadata, [metadata] * len(items))
        assert all(isinstance(item, Item) for item in mock.call_args.args[0])

    @pytest.mark.parametrize(
        "iterate",
        (pytest.param(False, id="get-one"), pytest.param(True, id="iterator")),
    )
    @ordered_message_cases
    async def test_waits_for_stream_delivery(
        self, queue: str, iterate: bool, batch: bool, expected: tuple[Any, Any]
    ) -> None:
        broker = self.get_broker(client_name=queue, apply_types=True)
        sub = broker.subscriber(stream=StreamSub(queue, batch=batch))

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()

            async def publish_when_blocked() -> None:
                await wait_for_stream_reader(client, queue)
                await broker.publish("first", stream=queue)
                await broker.publish("second", stream=queue)

            with anyio.fail_after(self.timeout):
                async with anyio.create_task_group() as tasks:
                    _ = tasks.start_soon(publish_when_blocked)
                    if iterate:
                        iterator = aiter(sub)
                        first = await anext(iterator)
                        second = await anext(iterator)
                    else:
                        first = await sub.get_one(timeout=self.timeout)
                        second = await sub.get_one(timeout=self.timeout)

        assert first is not None
        assert second is not None
        assert (await first.decode(), await second.decode()) == expected

    @ordered_message_cases
    @stream_cursor_cases
    async def test_get_one_reads_in_order(
        self,
        queue: str,
        batch: bool,
        expected: tuple[Any, Any],
        last_id: str | None,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, last_id=last_id, batch=batch))

        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("first", stream=queue)
            await broker.publish("second", stream=queue)
            first = await sub.get_one(timeout=self.timeout)
            assert first is not None
            second = await sub.get_one(timeout=self.timeout)
            assert second is not None
            assert (await first.decode(), await second.decode()) == expected
            with anyio.fail_after(self.timeout):
                assert await sub.get_one(timeout=0.01) is None

    @ordered_message_cases
    @stream_cursor_cases
    async def test_iterator_reads_in_order(
        self,
        queue: str,
        batch: bool,
        expected: tuple[Any, Any],
        last_id: str | None,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(stream=StreamSub(queue, last_id=last_id, batch=batch))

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

    @pytest.mark.parametrize(
        "payload",
        (
            pytest.param("before-start", id="text"),
            pytest.param({"data": "before-group"}, id="mapping"),
        ),
    )
    async def test_new_group_reads_from_start(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        payload: str | dict[str, str],
    ) -> None:
        broker = self.get_broker()

        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", last_id="0")
        )
        assert sub.last_id == "0"

        @sub
        async def handler(body: str | dict[str, str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish(payload, stream=queue)
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with(payload)

    @pytest.mark.parametrize(
        "payload",
        (
            pytest.param("before-start", id="text"),
            pytest.param({"data": "pending"}, id="mapping"),
        ),
    )
    async def test_existing_group_reads_pending_entry(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        payload: str | dict[str, str],
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", last_id="0")
        )
        async def handler(body: str | dict[str, str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.publish(payload, stream=queue)
            client = await broker.connect()
            await client.xgroup_create(queue, "workers", id="0")
            await client.xreadgroup("workers", "reader", {queue: ">"})
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)
        mock.assert_called_once_with(payload)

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
            pending = await client.xpending(queue, "workers")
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
            pending = await client.xpending(queue, "workers")
            assert (await first.decode(), await second.decode(), pending["pending"]) == (
                "one",
                "two",
                expected_pending,
            )

    @pytest.mark.parametrize(
        ("options", "no_ack", "payload"),
        (
            pytest.param({}, False, "hello", id="default"),
            pytest.param({}, True, {"data": "hello"}, id="default-no-ack"),
            pytest.param(
                {"ack_policy": AckPolicy.NACK_ON_ERROR}, False, "hello", id="auto-ack"
            ),
            pytest.param({"ack_policy": AckPolicy.MANUAL}, True, "hello", id="no-ack"),
        ),
    )
    async def test_successful_delivery_leaves_no_pending_entry(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        options: dict[str, AckPolicy],
        no_ack: bool,
        payload: str | dict[str, str],
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader", no_ack=no_ack),
            **options,
        )
        assert sub.last_id == ">"

        @sub
        async def handler(body: str | dict[str, str]) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert await client.exists(queue)
            with patch.object(client, "xack", wraps=client.xack) as command:
                with anyio.fail_after(self.timeout):
                    await broker.publish(payload, stream=queue)
                    await event.wait()
                await sub.stop()
            assert command.call_count == (0 if no_ack else 1)
            pending = await client.xpending(queue, "workers")
            assert (pending["pending"], await client.xlen(queue)) == (0, 1)
        mock.assert_called_once_with(payload)

    @pytest.mark.parametrize(
        "nack",
        (pytest.param(False, id="auto-ack"), pytest.param(True, id="nack")),
    )
    async def test_default_ack_policy_with_injected_message(
        self, queue: str, event: asyncio.Event, mock: MagicMock, nack: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader")
        )

        @sub
        async def handler(msg: RedisMessage) -> None:
            mock(await msg.decode())
            if nack:
                await msg.nack()
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            with patch.object(client, "xack", wraps=client.xack) as command:
                message_id = await broker.publish("hello", stream=queue)
                await asyncio.wait_for(event.wait(), self.timeout)
                await sub.stop()
            pending = await client.xpending(queue, "workers")

        mock.assert_called_once_with("hello")
        if nack:
            command.assert_not_called()
            assert pending["pending"] == 1
        else:
            command.assert_called_once_with(queue, "workers", message_id)
            assert pending["pending"] == 0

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
            with patch.object(client, "xack", wraps=client.xack) as command:
                with anyio.fail_after(self.timeout):
                    await broker.publish("hello", stream=queue)
                    await event.wait()
                await sub.stop()
            command.assert_not_called()
            pending = await client.xpending(queue, "workers")
            assert (pending["pending"], await client.xlen(queue)) == (1, 1)

    @pytest.mark.parametrize(
        ("options", "expected_pending"),
        (
            pytest.param({}, 0, id="delete-default"),
            pytest.param(
                {"ack_policy": AckPolicy.NACK_ON_ERROR}, 0, id="delete-auto-ack"
            ),
            pytest.param({"ack_policy": AckPolicy.MANUAL}, 1, id="delete-pending"),
        ),
    )
    async def test_delete_stream_entry(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        options: dict[str, AckPolicy],
        expected_pending: int,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"), **options
        )

        @sub
        async def handler(msg: RedisStreamMessage) -> None:
            mock(committed=msg.committed)
            await msg.delete()
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            assert await client.exists(queue)
            with patch.object(client, "xdel", wraps=client.xdel) as command:
                with anyio.fail_after(self.timeout):
                    await broker.publish("hello", stream=queue)
                    await event.wait()
                await sub.stop()
            command.assert_called_once()
            pending = await client.xpending(queue, "workers")
            assert (pending["pending"], await client.xlen(queue)) == (expected_pending, 0)
        mock.assert_called_once_with(committed=None)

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
            client = await broker.connect()
            with (
                patch.object(client, "xack", wraps=client.xack) as command,
                patch.object(
                    StreamMessage, "ack", spy_decorator(StreamMessage.ack)
                ) as ack,
            ):
                with anyio.fail_after(self.timeout):
                    await broker.publish("hello", stream=queue)
                    await event.wait()
                await sub.stop()
            ack.mock.assert_awaited_once()
            command.assert_called_once()
            pending = await client.xpending(queue, "workers")
            assert pending["pending"] == 0

    @pytest.mark.parametrize(
        "in_handler",
        (pytest.param(False, id="get-one"), pytest.param(True, id="handler")),
    )
    async def test_ack_with_deprecated_arguments(
        self,
        queue: str,
        event: asyncio.Event,
        in_handler: bool,
        recwarn: pytest.WarningsRecorder,
    ) -> None:
        broker = self.get_broker(apply_types=in_handler)
        legacy_client = MagicMock(xack=AsyncMock())

        sub = broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="reader"),
            ack_policy=AckPolicy.MANUAL,
        )

        async def ack(msg: RedisStreamMessage) -> None:
            await msg.ack(legacy_client, "legacy-group")
            event.set()

        if in_handler:
            sub(ack)

        async with self.patch_broker(broker):
            await broker.start()
            warnings.simplefilter("always", DeprecationWarning)
            message_id = await broker.publish("hello", stream=queue)
            if in_handler:
                await asyncio.wait_for(event.wait(), self.timeout)
            else:
                msg = await sub.get_one(timeout=self.timeout)
                assert msg is not None
                await ack(msg)
        deprecations = [w for w in recwarn if w.category is DeprecationWarning]
        assert len(deprecations) == 1
        assert "will be removed in 1.0.0" in str(deprecations[0].message)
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
            event.clear()
            await broker.publish("after-group", stream=queue)
            # A delayed supervisor restart must not outlive the terminal error.
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(event.wait(), timeout=1)
            assert not sub.running

        mock.assert_called_once_with("hello")
        app.exit.assert_called_once()
