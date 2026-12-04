from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, Union, cast

from typing_extensions import override
from zmqtt import QoS

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream._internal.types import P_HandlerParams, T_HandlerReturn
from faststream.mqtt.call_wrapper import MqttCallAssertions, MqttHandlerCallWrapper
from faststream.mqtt.response import MQTTPublishCommand
from faststream.response.publish_type import PublishType

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import PublisherMiddleware
    from faststream.mqtt.broker.config import MQTTBrokerConfig
    from faststream.response.response import PublishCommand

    from .config import MQTTPublisherConfig


class MQTTPublisher(MqttCallAssertions, PublisherUsecase):
    """Publisher for MQTT topics."""

    __slots__ = (
        "_address",
        "headers",
        "qos",
        "retain",
    )

    _outer_config: "MQTTBrokerConfig"
    _call_wrapper_class = MqttHandlerCallWrapper
    _read_field = MqttHandlerCallWrapper._read_field

    def __init__(
        self,
        config: "MQTTPublisherConfig",
        specification: "PublisherSpecification[Any, Any]",
    ) -> None:
        super().__init__(config, specification)

        self._address = config.address
        self.qos = config.qos
        self.retain = config.retain
        self.headers = config.headers or {}

    @override
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
    ) -> "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]":
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
            super().__call__(func),
        )

    @property
    def topic(self) -> str:
        # A Publisher's topic goes to the wire as it stands, prefix included.
        return self._address.add_prefix(self._outer_config.prefix).template

    @override
    async def publish(
        self,
        message: "SendableMessage",
        topic: str = "",
        *,
        qos: QoS | None = None,
        retain: bool | None = None,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> None:
        cmd = MQTTPublishCommand(
            message,
            topic=topic or self.topic,
            qos=qos if qos is not None else self.qos,
            retain=retain if retain is not None else self.retain,
            headers=self.headers | (headers or {}),
            correlation_id=correlation_id or self._outer_config.id_generator(),
            _publish_type=PublishType.PUBLISH,
        )

        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=(),
        )

    @override
    async def _publish(
        self,
        cmd: Union["PublishCommand", "MQTTPublishCommand"],
        *,
        _extra_middlewares: Iterable["PublisherMiddleware"],
    ) -> None:
        """Called in subscriber flow only."""
        cmd = MQTTPublishCommand.from_cmd(cmd)

        cmd.destination = cmd.destination or self.topic
        cmd.add_headers(self.headers, override=False)
        cmd.qos = cmd.qos or self.qos
        cmd.retain = cmd.retain or self.retain

        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=_extra_middlewares,
        )

    @override
    async def request(
        self,
        message: "SendableMessage",
        topic: str = "",
        *,
        correlation_id: str | None = None,
        reply_to: str = "",
        timeout: float | None = 30.0,
    ) -> Any:
        cmd = MQTTPublishCommand(
            message,
            topic=topic or self.topic,
            qos=self.qos,
            retain=self.retain,
            headers=self.headers,
            correlation_id=correlation_id or self._outer_config.id_generator(),
            reply_to=reply_to,
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        return await self._basic_request(
            cmd,
            producer=self._outer_config.producer,
        )
