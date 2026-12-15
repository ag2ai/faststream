from typing import TYPE_CHECKING, Any, Optional, Union, cast

from faststream._internal.kafka.decoder import decode_kafka_message
from faststream._internal.utils.path import match_path
from faststream.kafka._constants import NULL_VALUE_SIZE
from faststream.kafka.message import (
    FAKE_CONSUMER,
    ConsumerProtocol,
    KafkaMessage,
    KafkaRawMessage,
)

if TYPE_CHECKING:
    from re import Pattern

    from aiokafka import ConsumerRecord

    from faststream._internal.basic_types import DecodedMessage
    from faststream.message import StreamMessage


class AioKafkaParser:
    """A class to parse Kafka messages."""

    __slots__ = (
        "_consumer",
        "msg_class",
        "regex",
    )

    def __init__(
        self,
        msg_class: type[KafkaMessage],
        regex: Optional["Pattern[str]"],
    ) -> None:
        self.msg_class = msg_class
        self.regex = regex

        self._consumer: ConsumerProtocol = FAKE_CONSUMER

    def _setup(self, consumer: ConsumerProtocol) -> None:
        self._consumer = consumer

    async def parse_message(
        self,
        message: Union["ConsumerRecord", "KafkaRawMessage"],
    ) -> "StreamMessage[ConsumerRecord]":
        """Parses a Kafka message."""
        headers = {
            key: value.decode(errors="replace")
            for key, value in message.headers
            if value is not None
        }

        # aiokafka computes the wire size before calling a user deserializer.
        has_body = message.serialized_value_size != NULL_VALUE_SIZE
        parsed = self.msg_class(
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
        return cast("StreamMessage[ConsumerRecord]", parsed)

    async def decode_message(  # ruff: ignore[no-self-use]
        self,
        msg: "StreamMessage[ConsumerRecord]",
    ) -> "DecodedMessage":
        """Decodes a message."""
        return decode_kafka_message(msg)


class AioKafkaBatchParser(AioKafkaParser):
    __slots__ = ()

    async def parse_batch(
        self,
        message: tuple["ConsumerRecord", ...],
    ) -> "StreamMessage[tuple[ConsumerRecord, ...]]":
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

        parsed = self.msg_class(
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
        return cast("StreamMessage[tuple[ConsumerRecord, ...]]", parsed)

    async def decode_batch(
        self,
        msg: "StreamMessage[tuple[ConsumerRecord, ...]]",
    ) -> "DecodedMessage":
        """Decode a batch of messages."""
        # super() should be here due python can't find it in comprehension
        super_obj = cast("AioKafkaParser", super())

        return [
            decode_kafka_message(await super_obj.parse_message(m))
            for m in msg.raw_message
        ]
