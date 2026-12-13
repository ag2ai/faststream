from typing import TYPE_CHECKING

from typing_extensions import override

from faststream.prometheus import ConsumeAttrs, MetricsSettingsProvider
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream.message.message import StreamMessage


class ZMQMetricsSettingsProvider(
    MetricsSettingsProvider[ZMQRawMessage, ZMQPublishCommand],
):
    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "zmq"

    @override
    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[ZMQRawMessage]",
    ) -> ConsumeAttrs:
        raw = msg.raw_message
        return {
            "destination_name": raw.topic
            if raw.subscription is None
            else raw.subscription,
            "message_size": len(msg.body),
            "messages_count": 1,
        }

    @override
    def get_publish_destination_name_from_cmd(
        self,
        cmd: ZMQPublishCommand,
    ) -> str:
        return cmd.destination
