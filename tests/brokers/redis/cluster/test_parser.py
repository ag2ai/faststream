import asyncio
import json
from typing import Any
from unittest.mock import MagicMock, call

import anyio
import pytest
from redis.asyncio import RedisCluster

from faststream.redis import RedisMessage, StreamSub, TestRedisBroker
from faststream.redis.parser import BinaryMessageFormatV1
from tests.brokers.base.parser import CustomParserTestcase

from .basic import (
    RedisClusterTestcaseConfig,
    assert_tasks_completed,
)
from .settings import SettingsCluster


class PublisherFormat(BinaryMessageFormatV1):
    @classmethod
    async def encode(cls, **kwargs: Any) -> bytes:
        kwargs["headers"] = {**(kwargs.get("headers") or {}), "format": "publisher"}
        return await super().encode(**kwargs)


@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestCustomParser(RedisClusterTestcaseConfig, CustomParserTestcase):
    async def test_request_respect_decoder(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        async def custom_decoder(msg: Any, original: Any) -> Any:
            mock()
            return await original(msg)

        broker = self.get_broker(decoder=custom_decoder)

        @broker.subscriber(queue)
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                msg = await br.request("Hi!", queue)

        assert mock.call_count == 1
        await msg.decode()
        assert mock.call_count == 2


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestFormats(RedisClusterTestcaseConfig):
    @pytest.mark.connected()
    @pytest.mark.parametrize(
        ("wire", "expected"),
        (
            (b'{"data": "hello"}', b"hello"),
            (
                b"\x89BIN\r\n\x1a\n\x00\x01\x00\x00\x00\x12\x00\x00\x00\x14\x00\x00hello",
                b"hello",
            ),
            (b"hello world", b"hello world"),
        ),
    )
    async def test_forward_native_message(
        self,
        queue: str,
        settings: SettingsCluster,
        wire: bytes,
        expected: bytes,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        @broker.publisher(queue + ".reply", message_format=BinaryMessageFormatV1)
        async def forward(body: bytes) -> bytes:
            return body

        @broker.subscriber(queue + ".reply")
        async def receive(body: bytes) -> None:
            mock(body)
            event.set()

        async with broker:
            await broker.start()
            client = broker.config.broker_config.connection.client
            assert isinstance(client, RedisCluster)
            node = (await client.initialize()).get_node(
                host=settings.host, port=settings.port
            )
            assert node is not None
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(node.execute_command("PUBLISH", queue, wire)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)

        mock.assert_called_once_with(expected)

    @pytest.mark.connected()
    async def test_publish_uses_publisher_format(
        self, queue: str, event: asyncio.Event, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, message_format=PublisherFormat)

        @broker.subscriber(queue)
        async def handler(body: str, message: RedisMessage) -> None:
            mock(body, message.headers.get("format"))
            event.set()

        async with broker:
            await broker.start()
            done_tasks, pending_tasks = await asyncio.wait(
                (
                    asyncio.create_task(publisher.publish("hello")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )
            await assert_tasks_completed(done_tasks, pending_tasks)

        mock.assert_called_once_with("hello", "publisher")

    @pytest.mark.connected()
    async def test_request_uses_publisher_format(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, message_format=PublisherFormat)

        @broker.subscriber(queue)
        async def respond(body: str, message: RedisMessage) -> str:
            mock(body, message.headers.get("format"))
            return body.upper()

        async with broker:
            await broker.start()
            response = await publisher.request("hello", timeout=self.timeout)

        assert await response.decode() == "HELLO"
        mock.assert_called_once_with("hello", "publisher")

    @pytest.mark.connected()
    async def test_binary_fallback_to_json(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2552."""
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, last_id="0-0"), message_format=BinaryMessageFormatV1
        )
        async def handler(body: Any) -> None:
            mock(body)
            if mock.call_count == 2:
                event.set()

        data = {"name": "John", "age": "25"}
        async with broker:
            client = await broker.connect()
            await client.xadd(queue, data)
            await client.xadd(queue, {"data": json.dumps(data)})
            await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        assert mock.call_args_list == [call(data), call(data)]

    async def test_message_format(self, queue: str) -> None:
        broker = self.get_broker(message_format=BinaryMessageFormatV1)

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def handler(body: str) -> None: ...

        async with TestRedisBroker(broker) as br:
            await br.publish("hello", queue)
            handler.mock.assert_called_once_with("hello")
