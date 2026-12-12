from collections.abc import Iterable
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream.response import PublishCommand
from faststream.response.publish_type import PublishType
from faststream.zmq.config import Destination, ZMQPattern, message_topic
from faststream.zmq.parser import validate_metadata
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import PublisherMiddleware
    from faststream.zmq.broker.config import ZMQBrokerConfig
    from faststream.zmq.message import ZMQMessage
    from faststream.zmq.publisher.config import ZMQPublisherConfig


class ZMQPublisher(PublisherUsecase):
    __slots__ = ("_endpoint", "headers")
    _outer_config: "ZMQBrokerConfig"

    def __init__(
        self,
        config: "ZMQPublisherConfig",
        specification: "PublisherSpecification[Any, Any]",
    ) -> None:
        super().__init__(config, specification)
        self._endpoint = config.endpoint
        self.headers = config.headers or {}

    async def start(self) -> None:
        self.prepare()
        if self._outer_config.route(self.destination).pattern != ZMQPattern.REQ_REP:
            self._outer_config.connection.socket(self.destination, "publisher")

    @property
    def topic(self) -> str:
        return message_topic(self.destination)

    @property
    def destination(self) -> Destination:
        return self._endpoint.destination(self._outer_config.prefix)

    def prepare(self) -> None:
        self._outer_config.configure_endpoint(
            self._endpoint, role="publisher", prefix=self._outer_config.prefix
        )

    def _destination(self, endpoint: str, topic: str | None) -> Destination:
        if not endpoint and topic is None:
            self.prepare()
            return self.destination
        options = replace(
            self._endpoint,
            address=endpoint or self._endpoint.address,
            topic=topic if topic is not None else self._endpoint.topic,
        )
        return self._outer_config.configure_endpoint(
            options, role="publisher", prefix=self._outer_config.prefix
        )

    async def publish(
        self,
        message: "SendableMessage",
        endpoint: str = "",
        *,
        topic: str | None = None,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> None:
        validate_metadata(headers, correlation_id)
        await self._publish(
            ZMQPublishCommand(
                message,
                destination=self._destination(endpoint, topic),
                headers=headers,
                correlation_id=correlation_id,
                _publish_type=PublishType.PUBLISH,
            ),
            _extra_middlewares=(),
        )

    async def _publish(
        self, cmd: PublishCommand, *, _extra_middlewares: Iterable["PublisherMiddleware"]
    ) -> None:
        cmd = ZMQPublishCommand.from_cmd(cmd)
        self.prepare()
        cmd.route = cmd.route or self.destination
        cmd.destination = message_topic(cmd.route)
        cmd.add_headers(self.headers, override=False)
        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=_extra_middlewares,
        )

    async def request(
        self,
        message: "SendableMessage",
        endpoint: str = "",
        *,
        timeout: float = 5.0,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> "ZMQMessage":
        validate_metadata(headers, correlation_id)
        destination = self._destination(endpoint, None)
        response: ZMQMessage = await self._basic_request(
            ZMQPublishCommand(
                message,
                destination=destination,
                headers=self.headers | (headers or {}),
                correlation_id=correlation_id,
                timeout=timeout,
                _publish_type=PublishType.REQUEST,
            ),
            producer=self._outer_config.producer,
        )
        return response
