from collections.abc import Callable, Iterable
from copy import copy
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream._internal.endpoint.utils import ParserComposition
from faststream.exceptions import FeatureNotSupportedException, SetupError
from faststream.response import PublishCommand
from faststream.response.publish_type import PublishType
from faststream.zmq.config import Destination, ZMQPattern, message_topic
from faststream.zmq.parser import ZMQParser, validate_metadata
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import (
        P_HandlerParams,
        PublisherMiddleware,
        T_HandlerReturn,
    )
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

    def __call__(
        self,
        func: "Callable[P_HandlerParams, T_HandlerReturn]",
    ) -> "HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]":
        if self._endpoint.pattern == ZMQPattern.REQ_REP:
            msg = "REQ/REP publishers cannot decorate handlers. Use publisher.request() instead."
            raise SetupError(msg)
        return super().__call__(func)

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
        if self._endpoint.pattern == ZMQPattern.REQ_REP:
            msg = "Use request() for a req_rep route"
            raise FeatureNotSupportedException(msg)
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
        if not cmd.route:
            cmd.route = self.destination
        cmd.pattern = self._endpoint.pattern
        cmd.codec = self._outer_config.outbound_codec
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
        cmd = ZMQPublishCommand(
            message,
            headers=self.headers | (headers or {}),
            correlation_id=correlation_id,
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        config = self._outer_config
        if self._endpoint.pattern != ZMQPattern.REQ_REP or self._endpoint.bind:
            msg = "request() requires req_rep with publisher_bind=False"
            raise FeatureNotSupportedException(msg)
        self.prepare()
        cmd.route = endpoint or self.destination
        cmd.codec = config.outbound_codec
        producer = config.producer
        if config.broker_parser or config.broker_decoder or cmd.codec:
            producer = copy(producer)
            producer._parser = ZMQParser.response_parser(config.broker_parser)
            producer._decoder = ParserComposition(
                config.broker_decoder, (config.broker_codec or producer.codec).decode
            )
        response: ZMQMessage = await self._basic_request(cmd, producer=producer)
        return response
