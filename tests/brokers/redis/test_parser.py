import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anyio
import pytest

from faststream._internal._compat import json_dumps
from faststream.redis import RedisBroker, TestRedisBroker
from faststream.redis.message import RedisBatchStreamMessage, RedisStreamMessage
from faststream.redis.parser import BinaryMessageFormatV1, MessageFormat
from tests.brokers.base.parser import CustomParserTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.redis()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestCustomStreamMessage:
    async def test_single_message_from_raw_payload(self, async_mock: AsyncMock) -> None:
        message = RedisStreamMessage(
            raw_message={
                "type": "stream",
                "channel": "orders",
                "message_ids": [b"1-0"],
                "data": {},
            },
            body=b"order",
        )

        with pytest.warns(DeprecationWarning):
            await message.ack(redis=async_mock, group="workers")
        async_mock.xack.assert_awaited_once_with("orders", "workers", b"1-0")

    async def test_batch_message_from_raw_payload(self, async_mock: AsyncMock) -> None:
        message = RedisBatchStreamMessage(
            raw_message={
                "type": "bstream",
                "channel": "orders",
                "message_ids": [b"1-0", b"2-0"],
                "data": [{}, {}],
            },
            body=b"orders",
        )

        with pytest.warns(DeprecationWarning):
            await message.delete(redis=async_mock)
        async_mock.xdel.assert_awaited_once_with("orders", b"1-0", b"2-0")


@pytest.mark.connected()
@pytest.mark.redis()
class TestCustomParser(RedisTestcaseConfig, CustomParserTestcase):
    async def test_request_respect_decoder(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        async def custom_decoder(msg: Any, original: Any) -> Any:
            mock()
            return await original(msg)

        broker = self.get_broker(decoder=custom_decoder)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                msg = await br.request("Hi!", queue)

        assert mock.call_count == 1
        await msg.decode()
        assert mock.call_count == 2


@pytest.mark.parametrize(
    ("input", "should_be"),
    (
        pytest.param("", b"", id="empty"),
        pytest.param("plain text", b"plain text", id="plain text"),
        pytest.param(
            {"id": "12345678" * 4, "date": "2021-01-01T00:00:00Z"},
            json_dumps({"id": "12345678" * 4, "date": "2021-01-01T00:00:00Z"}),
            id="complex json",
        ),
        pytest.param(
            b"\x82\xa2id\xd9",
            b"\x82\xa2id\xd9",
            id="UTF-8 incompatible bytes",
        ),
    ),
)
@pytest.mark.redis()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
async def test_binary_message_encode_parse(input: Any, should_be: bytes) -> None:
    raw_message = await BinaryMessageFormatV1.encode(
        message=input, reply_to=None, headers=None, correlation_id="id"
    )
    parsed, _ = BinaryMessageFormatV1.parse(raw_message)
    assert parsed == should_be


@pytest.mark.redis()
@pytest.mark.redis_cluster()
def test_parse_json_with_binary_format() -> None:
    message = b'{"headers": {"correlation_id": 1, "reply_to": "service1", "content-type": "plain/text"}, "data": "hello"}'
    headers_should_be = {
        "correlation_id": 1,
        "reply_to": "service1",
        "content-type": "plain/text",
    }
    data_should_be = b"hello"
    parsed_data, parsed_headers = BinaryMessageFormatV1.parse(message)
    assert parsed_headers == headers_should_be
    assert parsed_data == data_should_be


@pytest.mark.parametrize(
    "headers",
    (
        None,
        {"city": ""},
        {"city": "Paris"},
        {"city": "Zürich"},
        {"city": "서울"},
        {"city": "6️⃣7️⃣"},
    ),
)
@pytest.mark.redis()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
async def test_binary_message_headers_encode_parse(
    headers: dict[str, str] | None,
) -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3343."""
    raw_message = await BinaryMessageFormatV1.encode(
        message="hello", reply_to=None, headers=headers, correlation_id="id"
    )

    assert BinaryMessageFormatV1.parse(raw_message) == (
        b"hello",
        {"correlation_id": "id", "content-type": "text/plain", **(headers or {})},
    )


@pytest.mark.redis()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestFormats:
    @pytest.mark.parametrize(
        ("message_format", "message"),
        (
            pytest.param(
                BinaryMessageFormatV1,
                b'{"data": "hello"}',
                id="json_envelope",
            ),
            pytest.param(
                BinaryMessageFormatV1,
                b"\x89BIN\x0d\x0a\x1a\x0a\x00\x01\x00\00\x00\x12\x00\x00\x00\x14\x00\x00hello",
                id="binary",
            ),
        ),
    )
    async def test_consume_in_different_formats(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        message_format: type[MessageFormat],
        message: bytes,
    ) -> None:
        broker = RedisBroker(apply_types=False)

        @broker.subscriber(queue, message_format=message_format)
        async def handler(msg: Any) -> None:
            event.set()
            mock(msg)

        async with broker:
            await broker.start()

            client = await broker.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(client.publish(queue, message)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )
        mock.assert_called_once_with(b"hello")

    @pytest.mark.parametrize(
        ("message_format", "message"),
        (
            pytest.param(
                BinaryMessageFormatV1,
                b'{"data": "hello"}',
                id="json_envelope",
            ),
            pytest.param(
                BinaryMessageFormatV1,
                b"\x89BIN\x0d\x0a\x1a\x0a\x00\x01\x00\00\x00\x12\x00\x00\x00\x14\x00\x00hello",
                id="binary",
            ),
        ),
    )
    async def test_publish_in_different_formats(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        message_format: type[MessageFormat],
        message: bytes,
    ) -> None:
        broker = RedisBroker(apply_types=False)

        @broker.subscriber(queue, message_format=message_format)
        @broker.publisher(queue + "resp", message_format=message_format)
        async def resp(msg: Any) -> Any:
            return msg

        @broker.subscriber(queue + "resp", message_format=message_format)
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with broker:
            await broker.start()

            client = await broker.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(client.publish(queue, message)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )
        mock.assert_called_once_with(b"hello")

    async def test_publisher_format_overrides_broker(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        broker = RedisBroker(
            apply_types=False,
            message_format=BinaryMessageFormatV1,
        )

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def resp(msg: Any) -> None:
            mock(msg)
            event.set()

        publisher = broker.publisher(queue, message_format=BinaryMessageFormatV1)

        async with broker:
            await broker.start()

            await asyncio.wait(
                (
                    asyncio.create_task(publisher.publish("Hi!")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )
        mock.assert_called_once_with("Hi!")

    async def test_parse_json_with_binary_format(
        self, queue: str, event: asyncio.Event, mock: MagicMock
    ) -> None:
        broker = RedisBroker(apply_types=False, message_format=BinaryMessageFormatV1)

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def resp(msg: Any) -> None:
            mock(msg)
            event.set()

        async with broker:
            await broker.start()

            client = await broker.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(client.publish(queue, "hello world")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )
        mock.assert_called_once_with(b"hello world")

    async def test_parse_response_with_publisher_format(self, queue: str) -> None:
        broker = RedisBroker(
            apply_types=False,
            message_format=None,  # type: ignore[arg-type]
        )

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def resp(msg: Any) -> Any:
            return "Response"

        publisher = broker.publisher(queue, message_format=BinaryMessageFormatV1)

        async with broker:
            await broker.start()

            response = await publisher.request("Hi!")
            assert response.body == b"Response"


@pytest.mark.asyncio()
@pytest.mark.redis()
class TestTestBrokerFormats:
    @pytest.mark.parametrize(
        ("msg_format"),
        (pytest.param(BinaryMessageFormatV1, id="binary"),),
    )
    async def test_formats(self, queue: str, msg_format: type["MessageFormat"]) -> None:
        broker = RedisBroker(apply_types=False, message_format=msg_format)

        @broker.subscriber(queue, message_format=msg_format)
        async def handler(msg: Any) -> None: ...

        async with TestRedisBroker(broker) as br:
            await br.publish("hello", queue)
            handler.mock.assert_called_once_with("hello")

    async def test_parse_json_with_binary_format(self, queue: str) -> None:
        broker = RedisBroker(apply_types=False, message_format=BinaryMessageFormatV1)

        @broker.subscriber(queue, message_format=BinaryMessageFormatV1)
        async def handler(msg: Any) -> None: ...

        async with TestRedisBroker(broker) as br:
            await br.publish("hello", queue)
            handler.mock.assert_called_once_with("hello")

    @pytest.mark.connected()
    async def test_binary_fallback_to_json(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2552."""
        broker = RedisBroker()

        @broker.subscriber(stream=queue, message_format=BinaryMessageFormatV1)
        async def handler(msg: Any) -> None:
            mock(msg)
            if mock.call_count == 2:
                event.set()

        data = {
            "name": "John",
            "age": "25",
        }

        async with broker:
            await broker.start()

            client = await broker.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(client.xadd(queue, data)),
                    asyncio.create_task(client.xadd(queue, {"data": json.dumps(data)})),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_with(data)
        assert mock.call_count == 2
