from typing import TYPE_CHECKING, Any

from opentelemetry.semconv.trace import SpanAttributes
from typing_extensions import override

from faststream.opentelemetry import TelemetrySettingsProvider
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream.message import StreamMessage


class ZMQTelemetrySettingsProvider(
    TelemetrySettingsProvider[ZMQRawMessage, ZMQPublishCommand],
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "zmq"

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[ZMQRawMessage]",
    ) -> dict[str, Any]:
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
        msg: "StreamMessage[ZMQRawMessage]",
    ) -> str:
        raw = msg.raw_message
        return raw.topic if raw.subscription is None else raw.subscription

    def get_publish_attrs_from_cmd(
        self,
        cmd: ZMQPublishCommand,
    ) -> dict[str, Any]:
        return {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_DESTINATION_NAME: cmd.destination,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: cmd.correlation_id,
        }

    @override
    def get_publish_destination_name(
        self,
        cmd: ZMQPublishCommand,
    ) -> str:
        return cmd.destination
