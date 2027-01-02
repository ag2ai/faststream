from typing import TYPE_CHECKING

from faststream._internal.endpoint.publisher.fake import FakePublisher
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream._internal.parser import CodecProto
    from faststream._internal.producer import ProducerProto
    from faststream.response import PublishCommand
    from faststream.zmq.message import ZMQReply


class ZMQReplyPublisher(FakePublisher):
    __slots__ = ("codec", "reply", "topic")

    def __init__(
        self,
        producer: "ProducerProto[ZMQPublishCommand]",
        topic: str,
        reply: "ZMQReply",
        codec: "CodecProto | None",
    ) -> None:
        super().__init__(producer=producer)
        self.topic = topic
        self.codec = codec
        self.reply = reply

    def patch_command(self, cmd: "PublishCommand") -> ZMQPublishCommand:
        command = ZMQPublishCommand.from_cmd(super().patch_command(cmd))
        command.route = self.topic
        command.reply = self.reply
        command.codec = self.codec
        return command
