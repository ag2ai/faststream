import math
from typing import TYPE_CHECKING, Union

from faststream.response import PublishCommand
from faststream.response.publish_type import PublishType
from faststream.zmq.config import Destination, RouteKey, ZMQPattern, message_topic

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.parser import CodecProto
    from faststream.zmq.message import ZMQReply


class ZMQPublishCommand(PublishCommand):
    def __init__(
        self,
        message: "SendableMessage",
        *,
        topic: str = "",
        destination: Destination | None = None,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
        timeout: float = 5.0,
        _publish_type: PublishType,
    ) -> None:
        route = destination if destination is not None else topic
        self._address = route.address if isinstance(route, RouteKey) else None
        if _publish_type in {PublishType.REQUEST, PublishType.REPLY}:
            self.pattern = ZMQPattern.REQ_REP
        elif isinstance(route, RouteKey):
            self.pattern = ZMQPattern.PUB_SUB
        else:
            self.pattern = ZMQPattern.PUSH_PULL
        self.reply: ZMQReply | None = None
        self.codec: CodecProto | None = None
        super().__init__(
            body=message,
            destination=message_topic(route),
            headers=headers,
            correlation_id=correlation_id,
            _publish_type=_publish_type,
        )
        if timeout < 0 or not math.isfinite(timeout):
            msg = "ZeroMQ request timeout must be finite, nonnegative seconds"
            raise ValueError(msg)
        self.timeout = timeout

    @property
    def route(self) -> Destination:
        if self._address is None:
            return self.destination
        return RouteKey(self._address, self.destination)

    @route.setter
    def route(self, value: Destination) -> None:
        self._address = value.address if isinstance(value, RouteKey) else None
        self.destination = message_topic(value)

    @classmethod
    def from_cmd(
        cls, cmd: Union[PublishCommand, "ZMQPublishCommand"]
    ) -> "ZMQPublishCommand":
        if isinstance(cmd, cls):
            return cmd
        return cls(
            cmd.body,
            topic=cmd.destination,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            _publish_type=cmd.publish_type,
        )
