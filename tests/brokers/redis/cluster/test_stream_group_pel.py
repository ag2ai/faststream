from unittest.mock import patch

import pytest

from faststream.exceptions import NackMessage
from faststream.redis import StreamSub
from faststream.redis.testing import PEL

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.fixture()
def pel() -> PEL:
    return PEL()


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestStreamGroupPEL(RedisClusterMemoryTestcaseConfig):
    async def test_different_groups_do_not_interfere(self, pel: PEL) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub("tasks", group="group-a", consumer="a1"))
        async def worker_a(msg: str) -> None:
            raise NackMessage

        @broker.subscriber(stream=StreamSub("tasks", group="group-b", consumer="b1"))
        async def worker_b(msg: str) -> None: ...

        async with self.patch_broker(broker, pel=pel) as br:
            await br.publish("data", stream="tasks")
            worker_a.mock.assert_called_once_with("data")
            worker_b.mock.assert_called_once_with("data")
            assert [group for _, _, group in pel.entries] == ["group-a"]

    async def test_no_ack_policy_skips_pel_tracking(self, pel: PEL) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub("tasks", no_ack=True))
        async def worker(msg: str) -> None: ...

        async with self.patch_broker(broker, pel=pel) as br:
            with patch.object(pel, "put") as put_mock:
                await br.publish("data", stream="tasks")

            worker.mock.assert_called_once_with("data")
            put_mock.assert_not_called()
            assert pel.entries == {}

    async def test_no_ack_policy_skips_pel_tracking_on_failure(self, pel: PEL) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub("tasks", no_ack=True))
        async def worker(msg: str) -> None:
            error_msg = "boom"
            raise ValueError(error_msg)

        async with self.patch_broker(broker, pel=pel) as br:
            with (
                patch.object(pel, "put") as put_mock,
                pytest.raises(ValueError, match="boom"),
            ):
                await br.publish("data", stream="tasks")

            worker.mock.assert_called_once_with("data")
            put_mock.assert_not_called()
            assert pel.entries == {}

    async def test_regular_consumer_skips_pending_entries(self, pel: PEL) -> None:
        worker_broker = self.get_broker()
        second_broker = self.get_broker()

        @worker_broker.subscriber(
            stream=StreamSub("tasks", group="workers", consumer="first")
        )
        async def worker(body: str) -> None:
            raise NackMessage

        @second_broker.subscriber(
            stream=StreamSub("tasks", group="workers", consumer="second")
        )
        async def second(body: str) -> None: ...

        async with self.patch_broker(worker_broker, second_broker, pel=pel):
            await worker_broker.publish("data", stream="tasks")
            worker.mock.assert_called_once_with("data")
            second.mock.assert_not_called()
            assert len(pel.entries) == 1

    async def test_claimer_reads_pending_entries(self, pel: PEL) -> None:
        worker_broker = self.get_broker()
        claim_broker = self.get_broker()

        @worker_broker.subscriber(
            stream=StreamSub("tasks", group="workers", consumer="first")
        )
        async def worker(body: str) -> None:
            raise NackMessage

        @claim_broker.subscriber(
            stream=StreamSub(
                "tasks", group="workers", consumer="second", min_idle_time=1000
            )
        )
        async def claimer(body: str) -> None: ...

        async with self.patch_broker(worker_broker, claim_broker, pel=pel):
            await worker_broker.publish("data", stream="tasks")
            worker.mock.assert_called_once_with("data")
            claimer.mock.assert_called_once_with("data")
            assert not pel.entries

    async def test_pel_not_cleared_without_a_claimer(self, pel: PEL) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub("tasks", group="workers", consumer="w1"))
        async def worker(msg: str) -> None:
            raise NackMessage

        async with self.patch_broker(broker, pel=pel) as br:
            await br.publish("data", stream="tasks")

            worker.mock.assert_called_once_with("data")
            assert len(pel.entries) == 1
