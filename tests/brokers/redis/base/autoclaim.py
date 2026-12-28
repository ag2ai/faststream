import asyncio
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, call, patch

import anyio
import pytest
import pytest_asyncio

from faststream.exceptions import NackMessage
from faststream.redis import StreamSub
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.brokers.redis.base.stream_claim import make_pending

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream.redis.subscriber.usecases import StreamSubscriber
    from faststream.redis.subscriber.usecases.basic import LogicSubscriber


class RedisAutoClaimTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.parametrize(
        ("consumer", "batch", "apply_types", "expected"),
        (
            pytest.param("retry", False, False, ["one", "two"], id="single"),
            pytest.param("first", False, True, ["one", "two"], id="same-consumer"),
            pytest.param("retry", True, False, [["one"], ["two"]], id="batch"),
        ),
    )
    async def test_handler_reclaims_nacked_messages(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
        consumer: str,
        batch: bool,
        apply_types: bool,
        expected: list[str] | list[list[str]],
    ) -> None:
        broker = self.get_broker(apply_types=apply_types)

        @broker.subscriber(stream=StreamSub(queue, group="workers", consumer="first"))
        async def first(body: str) -> None:
            mock(body)
            raise NackMessage

        sub: LogicSubscriber[Any, Any] = broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer=consumer, min_idle_time=50, batch=batch
            )
        )

        @sub
        async def retry(body: str | list[str]) -> None:
            mock2(body)
            if mock2.call_count == 2:
                event.set()

        async with self.patch_broker(broker):
            client = await broker.connect()
            with (
                patch.object(client, "xautoclaim", wraps=client.xautoclaim) as claim,
                patch.object(client, "xreadgroup", wraps=client.xreadgroup) as read,
            ):
                await broker.start()
                with anyio.fail_after(self.timeout):
                    await broker.publish("one", stream=queue)
                    await broker.publish("two", stream=queue)
                    await event.wait()

        assert claim.called
        assert {c.kwargs["consumername"] for c in read.call_args_list} == {"first"}
        assert mock.call_args_list == [call("one"), call("two")]
        assert mock2.call_args_list == [call(body) for body in expected]

    async def test_batch_reclaims_existing_pending_entry(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer="retry", min_idle_time=1, batch=True
            )
        )
        async def handler(body: list[dict[str, str]]) -> None:
            mock(body)
            event.set()

        data: SendableMessage = {"data": "pending"}
        async with self.patch_broker(broker):
            await make_pending(broker, queue, "workers", (data,))
            client = await broker.connect()
            with (
                patch.object(client, "xautoclaim", wraps=client.xautoclaim) as claim,
                patch.object(client, "xreadgroup", wraps=client.xreadgroup) as read,
            ):
                await broker.start()
                await asyncio.wait_for(event.wait(), self.timeout)
        claim.assert_called()
        read.assert_not_called()
        mock.assert_called_once_with([data])

    @pytest.mark.parametrize(
        ("register_before_start", "idle_ms", "payloads"),
        (
            pytest.param(True, 0, ("one", "two", "three"), id="pre-registered"),
            pytest.param(
                False,
                0,
                ({"data": "one"}, {"data": "two"}, {"data": "three"}),
                id="dynamic",
            ),
            pytest.param(
                False, 1, tuple({"data": f"msg{i}"} for i in range(5)), id="positive-idle"
            ),
        ),
    )
    @pytest.mark.parametrize(
        "iterate",
        (pytest.param(False, id="get-one"), pytest.param(True, id="iterator")),
    )
    async def test_cursor_wraps_over_pending_entries(
        self,
        queue: str,
        mock: MagicMock,
        iterate: bool,
        register_before_start: bool,
        idle_ms: int,
        payloads: tuple["SendableMessage", ...],
    ) -> None:
        broker = self.get_broker(apply_types=idle_ms > 0)
        stream = StreamSub(
            queue, group="workers", consumer="retry", min_idle_time=idle_ms
        )

        async with self.patch_broker(broker):
            if not register_before_start:
                await broker.start()
            await make_pending(broker, queue, "workers", payloads)
            await broker.publish("unread", stream=queue)
            subscriber = broker.subscriber(stream=stream)
            if register_before_start:
                await broker.start()
            iterator = aiter(subscriber) if iterate else None
            client = await broker.connect()

            async def wait_for_idle_entries() -> None:
                # The first entry must be eligible for a second delivery on wraparound.
                while True:
                    pending = await client.xpending_range(
                        queue, "workers", "-", "+", len(payloads)
                    )
                    if len(pending) == len(payloads) and all(
                        row["time_since_delivered"] >= idle_ms for row in pending
                    ):
                        return
                    await anyio.sleep(0.001)

            with (
                patch.object(client, "xautoclaim", wraps=client.xautoclaim) as claim,
                patch.object(client, "xreadgroup", wraps=client.xreadgroup) as read,
                anyio.fail_after(self.timeout),
            ):
                for _ in range(len(payloads) + 1):
                    if idle_ms:
                        await wait_for_idle_entries()
                    message = (
                        await anext(iterator)
                        if iterator is not None
                        else await subscriber.get_one()
                    )
                    assert message is not None
                    mock(await message.decode())

        assert claim.called
        read.assert_not_called()
        assert mock.call_args_list == [call(body) for body in (*payloads, payloads[0])]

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
            await client.xclaim(queue, "workers", "first", 0, [idle_id], idle=120000)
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

    @pytest.mark.parametrize(
        ("idle_ms", "has_unread"),
        (
            pytest.param(0, True, id="unread"),
            pytest.param(100, False, id="empty"),
        ),
    )
    async def test_get_one_without_pending_entries(
        self, queue: str, idle_ms: int, has_unread: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            stream=StreamSub(
                queue, group="workers", consumer="retry", min_idle_time=idle_ms
            )
        )

        async with self.patch_broker(broker):
            await broker.start()
            if has_unread:
                await broker.publish("unread", stream=queue)
            assert await subscriber.get_one(timeout=0.5) is None

    @pytest.mark.parametrize(
        ("idle_ms", "dynamic"),
        (pytest.param(0, False, id="unread"), pytest.param(1, True, id="positive-idle")),
    )
    async def test_get_one_skips_deleted_pending_entry(
        self, queue: str, idle_ms: int, dynamic: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        stream = StreamSub(
            queue, group="workers", consumer="retry", min_idle_time=idle_ms
        )

        async with self.patch_broker(broker):
            if dynamic:
                await broker.start()
            client = await broker.connect()
            message_id = await broker.publish({"data": "will_delete"}, stream=queue)
            await client.xgroup_create(queue, "workers", id="0")
            await client.xreadgroup("workers", "first", {queue: ">"}, count=1)
            await client.xclaim(queue, "workers", "first", 0, [message_id], idle=100)
            await client.xdel(queue, message_id)

            subscriber = broker.subscriber(stream=stream)
            if not dynamic:
                await broker.publish("unread", stream=queue)
                await broker.start()
            assert await subscriber.get_one(timeout=0.5) is None
