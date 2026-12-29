from unittest.mock import MagicMock

import pytest
from dirty_equals import IsPartialDict
from redis.asyncio import RedisCluster

from faststream.redis import StreamSub
from faststream.redis.annotations import RedisStreamMessage
from tests.brokers.redis.stream_claim import StreamClaimTestcase
from tests.marks import require_redis_v710

from .basic import (
    RedisClusterMemoryTestcaseConfig,
    RedisClusterTestcaseConfig,
)


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestXReadGroupClaim(RedisClusterTestcaseConfig, StreamClaimTestcase):
    client_cls = RedisCluster


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestXReadGroupClaimMemory(RedisClusterMemoryTestcaseConfig):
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
