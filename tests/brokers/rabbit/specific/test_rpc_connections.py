import asyncio

import anyio
import pytest
from aio_pika import connect_robust
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from faststream.rabbit import Channel, Connection, ConnectionPool, RabbitQueue
from tests.brokers.rabbit.basic import RabbitTestcaseConfig


@pytest.mark.connected()
@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestDirectReplyToChannels(RabbitTestcaseConfig):
    @pytest.mark.parametrize(
        "external",
        (
            pytest.param(False, id="implicit-and-explicit-default-channel"),
            pytest.param(True, id="external-pool-returns-same-connection"),
        ),
    )
    async def test_same_channel_serializes_requests(
        self, queue: str, *, external: bool
    ) -> None:
        default = Channel()
        broker = self.get_broker(default_channel=default)
        busy = anyio.Event()
        release = anyio.Event()
        received: list[str] = []

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            received.append(msg)
            busy.set()
            await release.wait()
            return msg

        singleton: AbstractRobustConnection | None = None
        slots = 0

        async def factory() -> AbstractRobustConnection:
            nonlocal singleton, slots
            slots += 1
            if singleton is None:
                singleton = await connect_robust()
            return singleton

        async with Pool[AbstractRobustConnection](factory, max_size=2) as pool:
            source = pool if external else None

            async def first_request() -> None:
                response = await broker.request(
                    "first", queue, connection=source, timeout=self.timeout
                )
                assert await response.decode() == "first"

            async with self.patch_broker(broker):
                await broker.start()
                async with anyio.create_task_group() as tasks:
                    _ = tasks.start_soon(first_request)
                    await busy.wait()
                    try:
                        with pytest.raises(TimeoutError):
                            await broker.request(
                                "second",
                                queue,
                                connection=source,
                                channel=default,
                                timeout=0.1,
                            )
                    finally:
                        release.set()

        assert received == ["first"]
        if external:
            assert slots == 2

    @pytest.mark.parametrize(
        ("source", "first_channel", "second_channel"),
        (
            pytest.param(Connection(), Channel(), Channel(), id="shared-connection"),
            pytest.param(ConnectionPool(max_size=2), None, None, id="bounded-pool"),
            pytest.param(ConnectionPool(), None, None, id="unlimited-pool"),
        ),
    )
    async def test_concurrent_requests(
        self,
        queue: str,
        source: Connection | ConnectionPool,
        first_channel: Channel | None,
        second_channel: Channel | None,
    ) -> None:
        broker = self.get_broker()
        both_arrived = anyio.Event()
        received: set[str] = set()

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            received.add(msg)
            if len(received) == 2:
                both_arrived.set()
            await both_arrived.wait()
            return msg

        async with self.patch_broker(broker):
            await broker.start()
            first, second = await asyncio.gather(
                broker.request(
                    "first",
                    queue,
                    connection=source,
                    channel=first_channel,
                    timeout=self.timeout,
                ),
                broker.request(
                    "second",
                    queue,
                    connection=source,
                    channel=second_channel,
                    timeout=self.timeout,
                ),
            )
        assert (await first.decode(), await second.decode()) == ("first", "second")

    async def test_pool_reusable_after_reply_timeout(self, queue: str) -> None:
        broker = self.get_broker(publisher_connection=ConnectionPool(max_size=1))
        delivered = anyio.Event()
        silent = f"{queue}-silent"

        @broker.subscriber(RabbitQueue(silent, exclusive=True), no_reply=True)
        async def ignore(_msg: str) -> None:
            delivered.set()

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            return msg

        async with self.patch_broker(broker):
            await broker.start()
            await broker.request("warmup", queue, timeout=self.timeout)
            with pytest.raises(TimeoutError):
                await broker.request("first", silent, timeout=0.2)
            with anyio.fail_after(self.timeout):
                await delivered.wait()
            result = await broker.request("second", queue, timeout=self.timeout)
            assert await result.decode() == "second"
