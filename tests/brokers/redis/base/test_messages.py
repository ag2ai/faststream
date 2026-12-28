from typing import Any
from unittest.mock import AsyncMock

import pytest

from faststream._internal._compat import json_dumps
from faststream.redis.message import RedisBatchStreamMessage, RedisStreamMessage
from faststream.redis.parser import BinaryMessageFormatV1

pytestmark = [
    pytest.mark.redis(),
    pytest.mark.redis_cluster(),
    pytest.mark.redis_sentinel(),
]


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
@pytest.mark.asyncio()
async def test_binary_message_encode_parse(input: Any, should_be: bytes) -> None:
    raw_message = await BinaryMessageFormatV1.encode(
        message=input, reply_to=None, headers=None, correlation_id="id"
    )
    parsed, _ = BinaryMessageFormatV1.parse(raw_message)
    assert parsed == should_be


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
        pytest.param(None, id="absent"),
        pytest.param({"city": ""}, id="empty"),
        pytest.param({"city": "Paris"}, id="ascii"),
        pytest.param({"city": "Zürich"}, id="latin"),
        pytest.param({"city": "서울"}, id="korean"),
        pytest.param({"city": "6️⃣7️⃣"}, id="emoji"),
    ),
)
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
