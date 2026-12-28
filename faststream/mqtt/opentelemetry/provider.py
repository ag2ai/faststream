from typing import TYPE_CHECKING

import zmqtt
from opentelemetry.semconv.trace import SpanAttributes
from typing_extensions import override

from faststream.mqtt.response import MQTTPublishCommand
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.opentelemetry.provider import TelemetrySettingsProvider, TraceAttributes

if TYPE_CHECKING:
    from faststream.message import StreamMessage


class MQTTTelemetrySettingsProvider(
    TelemetrySettingsProvider[zmqtt.Message, MQTTPublishCommand],
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "mqtt"

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[zmqtt.Message]",
    ) -> TraceAttributes:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(msg.body),
            MESSAGING_DESTINATION_PUBLISH_NAME: msg.raw_message.topic,
        }

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[zmqtt.Message]",
    ) -> str:
        return msg.raw_message.topic

    def get_publish_attrs_from_cmd(
        self,
        cmd: MQTTPublishCommand,
    ) -> TraceAttributes:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_DESTINATION_NAME: cmd.destination,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: cmd.correlation_id,
        }

    @override
    def get_publish_destination_name(
        self,
        cmd: MQTTPublishCommand,
    ) -> str:
        return cmd.destination
