import asyncio
from typing import Any

import anyio
import pytest
from redis.asyncio import Redis

from tests.brokers.redis.base.consume import wait_for_stream_reader

from .basic import SENTINELS, RedisSentinelTestcaseConfig

FAILOVER_GROUP = "faststream-failover"


@pytest.mark.redis_sentinel()
@pytest.mark.connected()
@pytest.mark.slow()
@pytest.mark.asyncio()
@pytest.mark.xdist_group("redis_sentinel_failover")
class TestFailover(RedisSentinelTestcaseConfig):
    async def test_pubsub_recovers_after_failover(self, queue: str) -> None:
        await self._check_recovery(queue, channel=queue)

    async def test_list_recovers_after_failover(self, queue: str) -> None:
        await self._check_recovery(queue, list=queue)

    async def test_stream_recovers_after_failover(self, queue: str) -> None:
        await self._check_recovery(queue, stream=queue)

    async def _check_recovery(self, queue: str, **destination: Any) -> None:
        broker = self.get_broker(sentinel_master_name=FAILOVER_GROUP, client_name=queue)
        received: asyncio.Queue[str] = asyncio.Queue()

        async def handler(body: str) -> None:
            received.put_nowait(body)

        broker.subscriber(**destination)(handler)
        host, port = SENTINELS[0]
        async with Redis(host=host, port=port) as sentinel, broker:
            before = await _ready_master(sentinel)
            client = await broker.connect()
            await broker.start()
            await broker.publish("before", **destination)
            assert await asyncio.wait_for(received.get(), self.timeout) == "before"

            assert (await client.client_info())["laddr"] == f"{host}:{before}"
            await sentinel.sentinel_failover(FAILOVER_GROUP)  # type: ignore[no-untyped-call]
            after = await _ready_master(sentinel, previous=before)

            async with Redis(host=host, port=after) as master:
                with anyio.fail_after(8):
                    if "stream" in destination:
                        # A reader left on the replica could still see the replicated message.
                        await wait_for_stream_reader(master, queue)
                    elif "channel" in destination:
                        # A publish before re-subscription would have no audience.
                        while not (await master.pubsub_numsub(queue))[0][1]:  # ruff: ignore[async-busy-wait]
                            await anyio.sleep(0.1)

            await broker.publish("after", **destination)
            assert await asyncio.wait_for(received.get(), 8) == "after"
            assert (await client.client_info())["laddr"] == f"{host}:{after}"


async def _ready_master(sentinel: "Redis[bytes]", previous: int | None = None) -> int:
    # Each test may inherit either master. Wait for the other node to replicate it.
    with anyio.fail_after(15):
        while True:
            master = (await sentinel.sentinel_masters())[FAILOVER_GROUP]  # type: ignore[no-untyped-call]
            port = int(master["port"])
            replicas = await sentinel.sentinel_slaves(FAILOVER_GROUP)  # type: ignore[no-untyped-call]
            if (
                port != previous
                and master["flags"] == "master"
                and len(replicas) == 1
                and replicas[0]["master-link-status"] == "ok"
                and replicas[0]["master-port"] == port
            ):
                assert {port, replicas[0]["port"]} == {6381, 6382}
                return port
            await anyio.sleep(0.1)
