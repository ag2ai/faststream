import asyncio
from unittest.mock import MagicMock

import anyio
import pytest

from faststream.redis import ListSub, RedisRouter, StreamSub
from tests.brokers.base.fastapi import FastAPILocalTestcase
from tests.brokers.base.future.fastapi import FastapiTestCase

stream_read_cases = pytest.mark.parametrize(
    ("last_id", "interval"),
    (pytest.param(None, 1000, id="latest"), pytest.param("0", 100, id="start")),
)


class RedisFastAPITestcase(FastapiTestCase):
    broker_router_class = RedisRouter

    async def test_path(self, queue: str, mock: MagicMock, event: asyncio.Event) -> None:
        router = self.router_class()
        loop = asyncio.get_running_loop()

        @router.subscriber(queue + ".{name}")
        def handler(msg: str, name: str) -> None:
            mock(msg, name)
            loop.call_soon_threadsafe(event.set)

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
    @stream_read_cases
    async def test_consume_stream(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        last_id: str | None,
        interval: int,
    ) -> None:
        router = self.router_class()

        @router.subscriber(
            stream=StreamSub(queue, last_id=last_id, polling_interval=interval)
        )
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
    @stream_read_cases
    async def test_consume_stream_batch(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        last_id: str | None,
        interval: int,
    ) -> None:
        router = self.router_class()

        @router.subscriber(
            stream=StreamSub(
                queue, batch=True, last_id=last_id, polling_interval=interval
            )
        )
        async def handler(msg: list[str]) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(router.broker) as broker:
            await broker.start()
            with anyio.fail_after(self.timeout):
                await broker.publish("hello", stream=queue)
                await event.wait()

        mock.assert_called_once_with(["hello"])


class RedisFastAPILocalTestcase(FastAPILocalTestcase):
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
