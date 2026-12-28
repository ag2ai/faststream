import asyncio
from typing import Any, cast
from unittest.mock import MagicMock

import anyio
import pytest
from typing_extensions import override

from faststream.redis import ListSub, RedisClusterBroker, RedisRouter, StreamSub
from faststream.redis.fastapi import RedisRouter as StreamRouter
from tests.brokers.base.fastapi import FastAPILocalTestcase
from tests.brokers.base.future.fastapi import FastapiTestCase

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


class ClusterStreamRouter(StreamRouter):
    broker_class = RedisClusterBroker

    @property
    @override
    def broker(self) -> RedisClusterBroker:
        return cast("RedisClusterBroker", super().broker)

    def __init__(self, url: str = "redis://localhost:7001", **kwargs: Any) -> None:
        super().__init__(url, **kwargs)


@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestRouter(RedisClusterTestcaseConfig, FastapiTestCase):
    router_class: type[ClusterStreamRouter] = ClusterStreamRouter
    broker_router_class = RedisRouter

    async def test_path(self, queue: str, mock: MagicMock, event: asyncio.Event) -> None:
        router = self.router_class()

        @router.subscriber(queue + ".{name}")
        def handler(msg: str, name: str) -> None:
            mock(msg, name)
            event.set()

        async with self.patch_broker(router.broker) as broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", f"{queue}.john")
                await event.wait()

        mock.assert_called_once_with("hello", "john")

    async def test_batch_real(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        router = self.router_class()

        @router.subscriber(list=ListSub(queue, batch=True, max_records=1))
        async def handler(msg: list[str]) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(router.broker) as broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hi", list=queue)
                await event.wait()

        mock.assert_called_once_with(["hi"])

    @pytest.mark.slow()
    async def test_consume_stream(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        router = self.router_class()

        @router.subscriber(stream=StreamSub(queue, last_id="0"))
        async def handler(msg: str) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(router.broker) as broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()

        mock.assert_called_once_with("hello")

    @pytest.mark.slow()
    async def test_consume_stream_batch(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        router = self.router_class()

        @router.subscriber(stream=StreamSub(queue, batch=True, last_id="0"))
        async def handler(msg: list[str]) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(router.broker) as broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()

        mock.assert_called_once_with(["hello"])


@pytest.mark.redis_cluster()
class TestRouterLocal(RedisClusterMemoryTestcaseConfig, FastAPILocalTestcase):
    router_class: type[ClusterStreamRouter] = ClusterStreamRouter
    broker_router_class = RedisRouter

    async def test_batch_testclient(self, queue: str, mock: MagicMock) -> None:
        router = self.router_class()

        @router.subscriber(list=ListSub(queue, batch=True, max_records=1))
        async def handler(msg: list[str]) -> None:
            mock(msg)

        async with self.patch_broker(router.broker) as broker:
            await broker.publish("hi", list=queue)

        mock.assert_called_once_with(["hi"])

    async def test_stream_batch_testclient(self, queue: str, mock: MagicMock) -> None:
        router = self.router_class()

        @router.subscriber(stream=StreamSub(queue, batch=True))
        async def handler(msg: list[str]) -> None:
            mock(msg)

        async with self.patch_broker(router.broker) as broker:
            await broker.publish("hi", stream=queue)

        mock.assert_called_once_with(["hi"])

    async def test_path(self, queue: str) -> None:
        router = self.router_class()

        @router.subscriber(queue + ".{name}")
        async def handler(name: str) -> str:
            return name

        async with self.patch_broker(router.broker) as broker:
            response = await broker.request("hi", f"{queue}.john", timeout=self.timeout)

        assert await response.decode() == "john"
