from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from faststream._internal.parser import DefaultCodec
from faststream.nats import JStream
from tests.brokers.base.codec import CodecTestcase

from .basic import NatsMemoryTestcaseConfig

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import DecodedMessage, SendableMessage
    from faststream.message import StreamMessage


class _PrefixCodec(DefaultCodec):
    def __init__(self, encode_mock: MagicMock | None = None) -> None:
        self.encode_mock = encode_mock

    async def encode(
        self,
        msg: "SendableMessage",
        serializer: Optional["SerializerProto"] = None,
    ) -> tuple[bytes, str | None]:
        if self.encode_mock is not None:
            self.encode_mock(msg)
        data, _ = await super().encode(msg, serializer)
        return b"PREFIX:" + data, "application/x-prefix"

    async def decode(self, msg: "StreamMessage[Any]") -> "DecodedMessage":
        if isinstance(msg.body, bytes) and msg.body.startswith(b"PREFIX:"):
            msg.body = msg.body.removeprefix(b"PREFIX:")
            msg.content_type = "application/json"
        return await super().decode(msg)


@pytest.mark.nats()
@pytest.mark.asyncio()
class TestNatsCodec(NatsMemoryTestcaseConfig, CodecTestcase):
    async def test_increment_counter_skips_custom_codec(self, queue: str) -> None:
        encode_mock = MagicMock()
        codec = _PrefixCodec(encode_mock=encode_mock)
        broker = self.get_broker(codec=codec)

        js = AsyncMock()
        js.publish.return_value = SimpleNamespace(stream=queue, seq=1, val="3")
        broker.config.js_producer.connect(js, serializer=None, codec=codec)

        value = await broker.increment_counter(queue, 3)

        assert value == 3
        encode_mock.assert_not_called()
        js.publish.assert_awaited_once()
        publish_kwargs = js.publish.call_args.kwargs
        assert publish_kwargs["payload"] == b""
        assert publish_kwargs["headers"] == {"content-type": "", "Nats-Incr": "+3"}

        # Regular publishes still encode payloads with the configured broker codec.
        await broker.publish(b"hello", queue, stream=queue)
        encode_mock.assert_called_once_with(b"hello")
        assert js.publish.call_args.kwargs["payload"] == b"PREFIX:hello"
        assert (
            js.publish.call_args.kwargs["headers"]["content-type"]
            == "application/x-prefix"
        )

    async def test_increment_counter_with_custom_codec_in_memory(
        self, queue: str
    ) -> None:
        broker = self.get_broker(codec=_PrefixCodec())
        received: list[Any] = []

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handler(msg: Any) -> None:
            received.append(msg)

        async with self.patch_broker(broker) as br:
            value = await br.increment_counter(queue, 2)

        assert value == 2
        assert received == [{"val": "2"}]
