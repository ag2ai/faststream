import asyncio
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from dirty_equals import HasLen, IsInt, IsPartialDict
from redis.exceptions import ResponseError

from faststream.redis import RedisBroker, StreamSub
from faststream.redis.annotations import RedisBatchStreamMessage, RedisStreamMessage
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.marks import require_redis_v710

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage


async def skip_without_claim_support(broker: RedisBroker) -> None:
    """XREADGROUP CLAIM needs Redis server 8.4+; there is no client-side gate for it."""
    client = await broker.connect()
    info = await client.info("server")
    major, minor, *_ = info["redis_version"].split(".")
    if (int(major), int(minor)) < (8, 4):
        pytest.skip("XREADGROUP CLAIM requires Redis server 8.4+")


async def make_pending(
    br: RedisBroker,
    queue: str,
    group: str,
    payloads: tuple["SendableMessage", ...] = ("pending_message",),
) -> None:
    """Publish and read as the `temp` consumer, leaving the entries pending."""
    for payload in payloads:
        await br.publish(payload, stream=queue)

    client = await br.connect()
    await client.xgroup_create(queue, group, id="0")

    await client.xreadgroup(
        groupname=group,
        consumername="temp",
        streams={queue: ">"},
        count=len(payloads) + 10,
    )


class StreamClaimTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.slow()
    @require_redis_v710
    async def test_consume_claimed_and_new_in_one_handler(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        received: list[tuple[Any, int, int]] = []

        @consume_broker.subscriber(
            stream=StreamSub(
                queue,
                group="claim_group",
                consumer="claimer",
                claim_min_idle_time=100,
            ),
        )
        async def handler(msg: str, message: RedisStreamMessage) -> None:
            received.append((
                msg,
                message.raw_message["delivery_counts"][0],
                message.raw_message["idle_times"][0],
            ))
            if len(received) >= 2:
                event.set()

        async with self.patch_broker(consume_broker) as br:
            await skip_without_claim_support(br)

            await make_pending(br, queue, "claim_group")
            await asyncio.sleep(0.3)
            await br.publish("new_message", stream=queue)

            await br.start()

            await asyncio.wait_for(event.wait(), self.timeout)

        # Claimed entries come first, with their previous deliveries and idle time
        assert received[:2] == [
            ("pending_message", IsInt(ge=1), IsInt(ge=100)),
            ("new_message", 0, 0),
        ]

    @pytest.mark.slow()
    @require_redis_v710
    async def test_batch_metadata_aligned(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        # Every delivery is kept: batches may split, and the in-flight batch
        # can be re-claimed before shutdown.
        snapshots: list[dict[str, Any]] = []

        @consume_broker.subscriber(
            stream=StreamSub(
                queue,
                group="batch_claim_group",
                consumer="claimer",
                batch=True,
                claim_min_idle_time=300,
            ),
        )
        async def handler(msg: list[Any], message: RedisBatchStreamMessage) -> None:
            snapshots.append(dict(message.raw_message))
            if sum(len(s["message_ids"]) for s in snapshots) >= 2:
                event.set()

        async with self.patch_broker(consume_broker) as br:
            await skip_without_claim_support(br)

            await make_pending(
                br,
                queue,
                "batch_claim_group",
                payloads=("first", "second"),
            )
            await asyncio.sleep(0.5)

            await br.start()

            await asyncio.wait_for(event.wait(), self.timeout)

        # Metadata is aligned with `message_ids` in every delivery
        for snap in snapshots:
            size = len(snap["message_ids"])
            assert snap == IsPartialDict({
                "delivery_counts": HasLen(size),
                "idle_times": HasLen(size),
            })

        # Only the first delivery of each original entry has predictable values
        entries = [
            entry
            for snap in snapshots
            for entry in zip(snap["delivery_counts"], snap["idle_times"], strict=True)
        ]
        assert entries[:2] == [(1, IsInt(ge=300))] * 2

    @pytest.mark.slow()
    @require_redis_v710
    async def test_repeated_get_one_keeps_claiming(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        async with self.patch_broker(broker) as br:
            await skip_without_claim_support(br)
            await br.start()

            await make_pending(
                br,
                queue,
                "repeat_claim_group",
                payloads=("first", "second"),
            )
            await asyncio.sleep(0.3)

            subscriber = br.subscriber(
                stream=StreamSub(
                    queue,
                    group="repeat_claim_group",
                    consumer="claimer",
                    claim_min_idle_time=100,
                ),
            )

            got: set[str] = set()
            for _ in range(2):
                message = await subscriber.get_one(timeout=3)
                assert message is not None
                assert message.raw_message == IsPartialDict({
                    "delivery_counts": [IsInt(ge=1)],
                    "idle_times": [IsInt(ge=100)],
                })
                got.add(await message.decode())

            assert got == {"first", "second"}
            # The group read cursor survived both reads
            assert subscriber.read_id == ">"

    @pytest.mark.slow()
    @require_redis_v710
    async def test_iterator_repeated_messages(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        async with self.patch_broker(broker) as br:
            await skip_without_claim_support(br)
            await br.start()

            await make_pending(
                br,
                queue,
                "iter_repeat_group",
                payloads=("first", "second"),
            )
            await asyncio.sleep(0.3)

            subscriber = br.subscriber(
                stream=StreamSub(
                    queue,
                    group="iter_repeat_group",
                    consumer="claimer",
                    claim_min_idle_time=100,
                ),
            )

            got: set[str] = set()
            async for message in subscriber:
                assert message.raw_message == IsPartialDict({
                    "delivery_counts": [IsInt(ge=1)],
                })
                got.add(await message.decode())
                if len(got) >= 2:
                    break

            assert got == {"first", "second"}
            assert subscriber.read_id == ">"

    @pytest.mark.slow()
    @require_redis_v710
    async def test_unsupported_server_stops_app(
        self,
        queue: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The global conftest disables the task supervisor; this test is about
        # not entering its restart loop, so turn it back on.
        monkeypatch.setenv("FASTSTREAM_SUPERVISOR_DISABLED", "0")

        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(
                queue,
                group="unsupported_group",
                consumer="claimer",
                claim_min_idle_time=100,
            ),
        )
        async def handler(msg: str) -> None: ...

        async with self.patch_broker(consume_broker) as br:
            fake_app = MagicMock()
            br.context.set_global("app", fake_app)

            reject = AsyncMock(side_effect=ResponseError("syntax error"))
            client = await br.connect()
            with patch.object(client, "xreadgroup", reject):
                await br.start()
                await asyncio.sleep(0.3)

                calls_after_stop = reject.call_count
                await asyncio.sleep(0.3)
                # The supervisor is live: a stable count proves the rejection
                # stops the subscriber instead of restarting it in a hot loop
                assert reject.call_count == calls_after_stop

                assert not br.subscribers[0].running
                fake_app.exit.assert_called_once()

    @pytest.mark.slow()
    @require_redis_v710
    async def test_concurrent_subscriber(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        received: list[Any] = []

        @consume_broker.subscriber(
            stream=StreamSub(
                queue,
                group="concurrent_claim_group",
                consumer="claimer",
                claim_min_idle_time=100,
            ),
            max_workers=2,
        )
        async def handler(msg: str) -> None:
            received.append(msg)
            if len(received) >= 2:
                event.set()

        async with self.patch_broker(consume_broker) as br:
            await skip_without_claim_support(br)

            await make_pending(br, queue, "concurrent_claim_group")
            await asyncio.sleep(0.3)
            await br.publish("new_message", stream=queue)

            await br.start()

            await asyncio.wait_for(event.wait(), self.timeout)

        assert set(received) == {"pending_message", "new_message"}

    async def test_no_metadata_without_option(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="plain_group", consumer="plain"),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            await br.publish("plain_message", stream=queue)

            message = await subscriber.get_one(timeout=3)

            assert message is not None
            assert set(message.raw_message) == {"type", "channel", "message_ids", "data"}


class StreamClaimMemoryTestcase(BaseTestcaseConfig[Any]):
    @require_redis_v710
    async def test_memory_broker_attaches_claim_metadata(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(
            stream=StreamSub(
                queue,
                group="memory_claim_group",
                consumer="claimer",
                claim_min_idle_time=100,
            ),
        )
        async def handler(msg: str, message: RedisStreamMessage) -> None:
            mock(message.raw_message)

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)

        mock.assert_called_once_with(
            IsPartialDict({"idle_times": [0], "delivery_counts": [0]})
        )
