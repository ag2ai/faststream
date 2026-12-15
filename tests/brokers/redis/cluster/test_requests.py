from typing import Any

import anyio
import pytest

from faststream.redis import StreamSub
from tests.brokers.redis.test_requests import RedisRequestsTestcase

from .basic import (
    RedisClusterMemoryTestcaseConfig,
    RedisClusterTestcaseConfig,
)


@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestRealRequests(RedisClusterTestcaseConfig, RedisRequestsTestcase):
    async def test_request_without_timeout_waits_for_reply(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        async def handler(msg: Any) -> str:
            await anyio.sleep(0.1)
            return "Response"

        async with self.patch_broker(broker):
            await broker.start()

            response = await broker.request(None, queue, timeout=None)

        assert await response.decode() == "Response"

    async def test_stream_request(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, last_id="0-0"))
        async def respond(body: str) -> str:
            return body.upper()

        async with self.patch_broker(broker):
            await broker.start()
            response = await broker.request("hello", stream=queue, timeout=self.timeout)

        assert await response.decode() == "HELLO"


@pytest.mark.redis_cluster()
class TestRequestTestClient(RedisClusterMemoryTestcaseConfig, RedisRequestsTestcase):
    pass
