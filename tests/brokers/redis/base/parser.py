import asyncio
import json
from typing import Any
from unittest.mock import MagicMock, call

import anyio
import pytest

from faststream.redis import RedisMessage, StreamSub
from faststream.redis.parser import BinaryMessageFormatV1
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.brokers.base.parser import CustomParserTestcase


class PublisherFormat(BinaryMessageFormatV1):
    @classmethod
    async def encode(cls, **kwargs: Any) -> bytes:
        kwargs["headers"] = {**(kwargs.get("headers") or {}), "format": "publisher"}
        return await super().encode(**kwargs)


class SubscriberFormat(BinaryMessageFormatV1):
    @classmethod
    def parse(cls, data: bytes) -> tuple[bytes, dict[str, Any]]:
        body, headers = super().parse(data)
        return body.upper(), headers


class RedisCustomParserTestcase(CustomParserTestcase):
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


class RedisFormatsTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.parametrize(
        ("wire", "expected"),
        (
            pytest.param(b'{"data": "hello"}', b"hello", id="json-envelope"),
            pytest.param(
                b"\x89BIN\r\n\x1a\n\x00\x01\x00\x00\x00\x12\x00\x00\x00\x14\x00\x00hello",
                b"hello",
                id="binary",
            ),
            pytest.param(b"hello world", b"hello world", id="raw"),
        ),
    )
    async def test_forward_native_message(
        self,
        queue: str,
        wire: bytes,
        expected: bytes,
        event: asyncio.Event,
        mock: MagicMock,
        mock2: MagicMock,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        @broker.publisher(queue + ".reply", message_format=BinaryMessageFormatV1)
        async def forward(body: bytes) -> bytes:
            mock2(body)
            return body

        @broker.subscriber(queue + ".reply")
        async def receive(body: bytes) -> None:
            mock(body)
            event.set()

        async with self.patch_broker(broker):
            await broker.start()

            client = await broker.connect()
            with anyio.fail_after(self.timeout):
                await client.publish(queue, wire)
                await event.wait()

        mock2.assert_called_once_with(expected)
        mock.assert_called_once_with(expected)

    async def test_publish_uses_publisher_format(
        self, queue: str, event: asyncio.Event, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, message_format=PublisherFormat)

        @broker.subscriber(queue)
        async def handler(body: str, message: RedisMessage) -> None:
            mock(body, message.headers.get("format"))
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            with anyio.fail_after(self.timeout):
                await publisher.publish("hello")
                await event.wait()

        mock.assert_called_once_with("hello", "publisher")

    async def test_request_uses_publisher_format(
        self, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, message_format=PublisherFormat)

        @broker.subscriber(queue)
        async def respond(body: str, message: RedisMessage) -> str:
            mock(body, message.headers.get("format"))
            return body.upper()

        async with self.patch_broker(broker):
            await broker.start()
            response = await publisher.request("hello", timeout=self.timeout)

        assert await response.decode() == "HELLO"
        mock.assert_called_once_with("hello", "publisher")

    async def test_parse_response_with_publisher_format(self, queue: str) -> None:
        broker = self.get_broker(message_format=None)
        publisher = broker.publisher(queue, message_format=BinaryMessageFormatV1)

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def respond(body: str) -> str:
            return "Response"

        async with self.patch_broker(broker):
            await broker.start()
            response = await publisher.request("Hi!", timeout=self.timeout)

        assert response.body == b"Response"

    @pytest.mark.parametrize(
        "live",
        (pytest.param(False, id="backlog"), pytest.param(True, id="live")),
    )
    async def test_binary_fallback_to_json(
        self, queue: str, mock: MagicMock, event: asyncio.Event, live: bool
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2552."""
        broker = self.get_broker(apply_types=live)

        @broker.subscriber(
            stream=queue if live else StreamSub(queue, last_id="0-0"),
            message_format=BinaryMessageFormatV1,
        )
        async def handler(body: Any) -> None:
            mock(body)
            if mock.call_count == 2:
                event.set()

        data = {"name": "John", "age": "25"}
        async with self.patch_broker(broker):
            client = await broker.connect()
            if live:
                await broker.start()
                await asyncio.gather(
                    client.xadd(queue, data),
                    client.xadd(queue, {"data": json.dumps(data)}),
                )
            else:
                await client.xadd(queue, data)
                await client.xadd(queue, {"data": json.dumps(data)})
                await broker.start()
            await asyncio.wait_for(event.wait(), self.timeout)

        assert mock.call_args_list == [call(data), call(data)]


class RedisTestBrokerFormatsTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.parametrize(
        ("message_format", "expected"),
        (
            pytest.param(BinaryMessageFormatV1, "hello", id="broker-format"),
            pytest.param(SubscriberFormat, "HELLO", id="subscriber-override"),
        ),
    )
    async def test_message_format(
        self, queue: str, message_format: type[BinaryMessageFormatV1], expected: str
    ) -> None:
        broker = self.get_broker(message_format=BinaryMessageFormatV1)

        @broker.subscriber(queue, message_format=message_format)
        async def handler(body: str) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            handler.mock.assert_called_once_with(expected)
