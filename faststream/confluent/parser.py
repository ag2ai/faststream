from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from faststream._internal.kafka.decoder import decode_kafka_message

from .message import FAKE_CONSUMER, KafkaMessage

if TYPE_CHECKING:
    from collections.abc import Sequence

    from confluent_kafka import Message

    from faststream._internal.basic_types import DecodedMessage
    from faststream.message import StreamMessage

    from .message import ConsumerProtocol

    # Type of headers returned by confluent_kafka Message.headers()
    _HeadersInput = (
        dict[str, str | bytes | None]
        | list[tuple[str, str | bytes | None]]
        | tuple[tuple[str, str | bytes | None], ...]
    )


class AsyncConfluentParser:
    """A class to parse Kafka messages."""

    __slots__ = (
        "_consumer",
        "_is_manual",
        "_is_manual_getter",
    )

    def __init__(
        self,
        is_manual: bool = False,
        *,
        is_manual_getter: Callable[[], bool] | None = None,
    ) -> None:
        self._is_manual = is_manual
        self._is_manual_getter = is_manual_getter
        self._consumer: ConsumerProtocol = FAKE_CONSUMER

    @property
    def is_manual(self) -> bool:
        if self._is_manual_getter is not None:
            return self._is_manual_getter()
        return self._is_manual

    def _setup(self, consumer: "ConsumerProtocol") -> None:
        self._consumer = consumer

    async def parse_message(
        self,
        message: "Message",
    ) -> KafkaMessage:
        """Parses a Kafka message."""
        headers = _parse_msg_headers(cast("_HeadersInput", message.headers() or ()))

        value = message.value()
        offset = message.offset()
        _, timestamp = message.timestamp()

        return KafkaMessage(
            body=value or b"",
            has_body=value is not None,
            headers=headers,
            reply_to=headers.get("reply_to", ""),
            content_type=headers.get("content-type"),
            message_id=f"{offset}-{timestamp}",
            correlation_id=headers.get("correlation_id"),
            raw_message=message,
            consumer=self._consumer,
            is_manual=self.is_manual,
        )

    async def parse_batch(
        self,
        message: tuple["Message", ...],
    ) -> KafkaMessage:
        """Parses a batch of messages from a Kafka consumer."""
        body: list[Any] = []
        missing: list[bool] = []
        batch_headers: list[dict[str, str]] = []

        first = message[0]
        last = message[-1]

        for m in message:
            value = m.value()
            body.append(value or b"")
            missing.append(value is None)
            batch_headers.append(
                _parse_msg_headers(cast("_HeadersInput", m.headers() or ()))
            )

        headers = next(iter(batch_headers), {})

        _, first_timestamp = first.timestamp()

        return KafkaMessage(
            body=body,
            headers=headers,
            batch_headers=batch_headers,
            _batch_body_missing=tuple(missing),
            reply_to=headers.get("reply_to", ""),
            content_type=headers.get("content-type"),
            message_id=f"{first.offset()}-{last.offset()}-{first_timestamp}",
            correlation_id=headers.get("correlation_id"),
            raw_message=message,
            consumer=self._consumer,
            is_manual=self.is_manual,
        )

    async def decode_message(  # ruff: ignore[unused-self]
        self,
        msg: "StreamMessage[Message]",
    ) -> "DecodedMessage":
        """Decodes a message."""
        return decode_kafka_message(msg)

    async def decode_batch(
        self,
        msg: "StreamMessage[tuple[Message, ...]]",
    ) -> "DecodedMessage":
        """Decode a batch of messages."""
        return [
            decode_kafka_message(await self.parse_message(m)) for m in msg.raw_message
        ]


def _parse_msg_headers(headers: "_HeadersInput") -> dict[str, str]:
    """Decode header values into a text view without changing the native message."""
    if isinstance(headers, dict):
        seq: Sequence[tuple[str, bytes | str | None]] = list(headers.items())
    else:
        seq = headers
    return {
        key: (value if isinstance(value, str) else value.decode(errors="replace"))
        for key, value in seq
        if value is not None
    }
