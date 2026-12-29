from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Optional, Protocol, TypeVar

from faststream._internal.kafka.decoder import decode_kafka_message
from faststream._internal.utils.path import match_path
from faststream.kafka._constants import NULL_VALUE_SIZE
from faststream.kafka.message import (
    FAKE_CONSUMER,
    ConsumerProtocol,
    KafkaAckableMessage,
    KafkaMessage,
    KafkaRawT,
)

if TYPE_CHECKING:
    from re import Pattern

    from aiokafka import ConsumerRecord

    from faststream._internal.basic_types import DecodedMessage
    from faststream.message import StreamMessage


_RecordT = TypeVar("_RecordT", bound="ConsumerRecord[Any, Any]")


class _MessageFactory(Protocol):
    def __call__(
        self, *, raw_message: KafkaRawT, consumer: ConsumerProtocol, **kwargs: Any
    ) -> KafkaMessage[KafkaRawT]: ...


class AioKafkaParser:
    """A class to parse Kafka messages."""

    __slots__ = (
        "_consumer",
        "_is_ack_first",
        "_msg_class",
        "regex",
    )
    _msg_class: _MessageFactory
    _is_ack_first: Callable[[], bool] | None
    _consumer: ConsumerProtocol

    def __init__(
        self,
        msg_class: type[KafkaMessage[Any]],
        regex: Optional["Pattern[str]"],
        *,
        is_ack_first: Callable[[], bool] | None = None,
    ) -> None:
        self._msg_class = msg_class
        self._is_ack_first = is_ack_first
        self.regex = regex

        self._consumer = FAKE_CONSUMER

    @property
    def msg_class(self) -> _MessageFactory:
        if self._is_ack_first is not None:
            return KafkaMessage if self._is_ack_first() else KafkaAckableMessage
        return self._msg_class

    def _setup(self, consumer: ConsumerProtocol) -> None:
        self._consumer = consumer

    async def parse_message(
        self,
        message: _RecordT,
    ) -> KafkaMessage[_RecordT]:
        """Parses a Kafka message."""
        headers = {
            key: value.decode(errors="replace")
            for key, value in message.headers
            if value is not None
        }

        # aiokafka computes the wire size before calling a user deserializer.
        has_body = message.serialized_value_size != NULL_VALUE_SIZE
        return self.msg_class(
            body=message.value or b"",
            has_body=has_body,
            headers=headers,
            reply_to=headers.get("reply_to", ""),
            content_type=headers.get("content-type"),
            message_id=f"{message.offset}-{message.timestamp}",
            correlation_id=headers.get("correlation_id"),
            raw_message=message,
            path=match_path(self.regex, message.topic),
            consumer=getattr(message, "consumer", self._consumer),
        )

    async def decode_message(  # ruff: ignore[unused-self]
        self,
        msg: "StreamMessage[_RecordT]",
    ) -> "DecodedMessage":
        """Decodes a message."""
        return decode_kafka_message(msg)


class AioKafkaBatchParser(AioKafkaParser):
    __slots__ = ()

    async def parse_batch(
        self,
        message: tuple[_RecordT, ...],
    ) -> KafkaMessage[tuple[_RecordT, ...]]:
        """Parses a batch of messages from a Kafka consumer."""
        body: list[Any] = []
        batch_headers: list[dict[str, str]] = []

        first = message[0]
        last = message[-1]

        for m in message:
            body.append(m.value or b"")
            batch_headers.append({
                key: value.decode(errors="replace")
                for key, value in m.headers
                if value is not None
            })

        headers = next(iter(batch_headers), {})

        return self.msg_class(
            body=body,
            headers=headers,
            batch_headers=batch_headers,
            _batch_body_missing=tuple(
                record.serialized_value_size == NULL_VALUE_SIZE for record in message
            ),
            reply_to=headers.get("reply_to", ""),
            content_type=headers.get("content-type"),
            message_id=f"{first.offset}-{last.offset}-{first.timestamp}",
            correlation_id=headers.get("correlation_id"),
            raw_message=message,
            path=match_path(self.regex, first.topic),
            consumer=self._consumer,
        )

    async def decode_batch(
        self,
        msg: "StreamMessage[tuple[_RecordT, ...]]",
    ) -> "DecodedMessage":
        """Decode a batch of messages."""
        parse_message = super().parse_message

        return [decode_kafka_message(await parse_message(m)) for m in msg.raw_message]
