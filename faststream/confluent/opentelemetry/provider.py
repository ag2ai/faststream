from collections.abc import Sequence
from typing import TYPE_CHECKING, Union, cast

from opentelemetry.semconv.trace import SpanAttributes
from typing_extensions import override

from faststream._internal.types import MsgType
from faststream.confluent.response import KafkaPublishCommand
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.opentelemetry.provider import TelemetrySettingsProvider, TraceAttributes

if TYPE_CHECKING:
    from confluent_kafka import Message

    from faststream.message import StreamMessage
    from faststream.response import PublishCommand


class BaseConfluentTelemetrySettingsProvider(
    TelemetrySettingsProvider[MsgType, KafkaPublishCommand]
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "kafka"

    def get_publish_attrs_from_cmd(self, cmd: "KafkaPublishCommand") -> TraceAttributes:
        attrs: TraceAttributes = {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_DESTINATION_NAME: cmd.destination,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: cmd.correlation_id,
        }

        if cmd.partition is not None:
            attrs[SpanAttributes.MESSAGING_KAFKA_DESTINATION_PARTITION] = cmd.partition

        if cmd.key is not None:
            attrs[SpanAttributes.MESSAGING_KAFKA_MESSAGE_KEY] = cmd.key

        return attrs

    @override
    def get_publish_destination_name(self, cmd: "PublishCommand") -> str:
        return cmd.destination


class ConfluentTelemetrySettingsProvider(
    BaseConfluentTelemetrySettingsProvider["Message"],
):
    __slots__ = ()

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[Message]",
    ) -> TraceAttributes:
        attrs: TraceAttributes = {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(msg.body),
            SpanAttributes.MESSAGING_KAFKA_DESTINATION_PARTITION: msg.raw_message.partition(),
            SpanAttributes.MESSAGING_KAFKA_MESSAGE_OFFSET: msg.raw_message.offset(),
            SpanAttributes.MESSAGING_DESTINATION_NAME: msg.raw_message.topic(),
            MESSAGING_DESTINATION_PUBLISH_NAME: msg.raw_message.topic(),
        }

        if (key := msg.raw_message.key()) is not None:
            attrs[SpanAttributes.MESSAGING_KAFKA_MESSAGE_KEY] = key

        return attrs

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[Message]",
    ) -> str:
        return cast("str", msg.raw_message.topic())


class BatchConfluentTelemetrySettingsProvider(
    BaseConfluentTelemetrySettingsProvider[tuple["Message", ...]],
):
    __slots__ = ()

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[tuple[Message, ...]]",
    ) -> TraceAttributes:
        raw_message = msg.raw_message[0]
        attrs: TraceAttributes = {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT: len(msg.raw_message),
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(
                bytearray().join(cast("Sequence[bytes]", msg.body)),
            ),
            SpanAttributes.MESSAGING_KAFKA_DESTINATION_PARTITION: raw_message.partition(),
        }

        topic = raw_message.topic()
        if all(record.topic() == topic for record in msg.raw_message):
            attrs[SpanAttributes.MESSAGING_DESTINATION_NAME] = topic

        # Keep the legacy topic when the SDK drops older attributes at its limit.
        attrs[MESSAGING_DESTINATION_PUBLISH_NAME] = topic
        return attrs

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[tuple[Message, ...]]",
    ) -> str:
        return cast("str", msg.raw_message[0].topic())


def telemetry_attributes_provider_factory(
    msg: Union["Message", Sequence["Message"], None],
) -> ConfluentTelemetrySettingsProvider | BatchConfluentTelemetrySettingsProvider:
    if isinstance(msg, Sequence):
        return BatchConfluentTelemetrySettingsProvider()
    return ConfluentTelemetrySettingsProvider()
