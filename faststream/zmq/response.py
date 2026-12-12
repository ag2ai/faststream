import math
from typing import TYPE_CHECKING, Union

from faststream.response import PublishCommand
from faststream.zmq.config import Destination, message_topic

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream.response.publish_type import PublishType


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
        _publish_type: "PublishType",
    ) -> None:
        self.route = destination if destination is not None else topic
        super().__init__(
            body=message,
            destination=message_topic(self.route),
            headers=headers,
            correlation_id=correlation_id,
            _publish_type=_publish_type,
        )
        if timeout < 0 or not math.isfinite(timeout):
            msg = "ZeroMQ request timeout must be finite, nonnegative seconds"
            raise ValueError(msg)
        self.timeout = timeout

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
