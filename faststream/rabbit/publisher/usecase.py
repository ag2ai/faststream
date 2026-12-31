from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, Optional, Union, cast

from typing_extensions import Unpack, override

from faststream._internal.constants import EMPTY
from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream._internal.types import P_HandlerParams, T_HandlerReturn
from faststream._internal.utils.data import filter_by_dict
from faststream.rabbit.address import (
    broker_exchange,
    broker_queue,
    broker_routing_key,
    publisher_routing_key,
)
from faststream.rabbit.call_wrapper import RabbitCallAssertions, RabbitHandlerCallWrapper
from faststream.rabbit.configs import broker as broker_config
from faststream.rabbit.response import RabbitPublishCommand
from faststream.rabbit.schemas import RabbitExchange, RabbitQueue
from faststream.response.publish_type import PublishType

from .options import BasicMessageOptions, PublishKwargs, PublishOptions

if TYPE_CHECKING:
    import aiormq

    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import PublisherMiddleware
    from faststream.rabbit.configs import RabbitBrokerConfig
    from faststream.rabbit.connection import ConnectionSource
    from faststream.rabbit.message import RabbitMessage
    from faststream.rabbit.schemas import Channel
    from faststream.rabbit.types import AioPikaSendableMessage
    from faststream.response.response import PublishCommand

    from .config import RabbitPublisherConfig


class RabbitPublisher(RabbitCallAssertions, PublisherUsecase["RabbitBrokerConfig"]):
    """A class to represent a RabbitMQ publisher."""

    __slots__ = (
        "_connection",
        "_exchange",
        "_message_options",
        "_queue",
        "_routing_address",
        "channel",
        "headers",
        "publish_options",
        "reply_to",
        "timeout",
    )

    _call_wrapper_class = RabbitHandlerCallWrapper

    def __init__(
        self,
        config: "RabbitPublisherConfig",
        specification: "PublisherSpecification[RabbitBrokerConfig, Any]",
    ) -> None:
        super().__init__(config, specification)

        self._queue = config.queue
        self._routing_address = config.routing_address
        self._exchange = config.exchange
        self._connection = broker_config.PublisherConnection(config.connection)
        self.channel = config.channel

        self.headers = config.message_kwargs.pop("headers") or {}
        self.reply_to = config.message_kwargs.pop("reply_to", None) or ""
        self.timeout = config.message_kwargs.pop("timeout", None)

        message_options, _ = filter_by_dict(
            BasicMessageOptions,
            dict(config.message_kwargs),
        )
        self._message_options = message_options

        publish_options, _ = filter_by_dict(PublishOptions, dict(config.message_kwargs))
        self.publish_options = publish_options

    @override
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
    ) -> "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]":
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "RabbitHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
            super().__call__(func),
        )

    @property
    def connection(self) -> "ConnectionSource | None":
        return self._connection.resolve(self._outer_config)

    @property
    def queue(self) -> "RabbitQueue":
        return broker_queue(self._outer_config, self._queue)

    @property
    def exchange(self) -> "RabbitExchange":
        return broker_exchange(self._outer_config, self._exchange)

    @property
    def routing_key(self) -> str:
        return broker_routing_key(self._outer_config, self._routing_address)

    @property
    def message_options(self) -> "BasicMessageOptions":
        if self._outer_config.app_id and "app_id" not in self._message_options:
            message_options = self._message_options.copy()
            message_options["app_id"] = self._outer_config.app_id
            return message_options

        return self._message_options

    def routing(
        self,
        *,
        queue: Union["RabbitQueue", str, None] = None,
        routing_key: str = "",
    ) -> str:
        return publisher_routing_key(
            self._outer_config,
            self._routing_address,
            self._queue,
            queue_override=queue,
            routing_key_override=routing_key,
        )

    async def start(self) -> None:
        connection = self.connection
        if (exchange := self.exchange).name:
            declarer = self._outer_config.declarer
            if connection is None and self._outer_config.connection is None:
                if self.channel is None:
                    await declarer.declare_exchange(exchange)
                else:
                    await declarer.declare_exchange(exchange, channel=self.channel)
            else:
                async with declarer.acquire(
                    connection=connection, channel=self.channel
                ) as physical:
                    await declarer.declare_exchange(exchange, physical=physical)
        return await super().start()

    @override
    async def publish(
        self,
        message: "AioPikaSendableMessage",
        queue: Union["RabbitQueue", str, None] = None,
        exchange: Union["RabbitExchange", str, None] = None,
        *,
        routing_key: str = "",
        connection: "ConnectionSource | None" = EMPTY,
        channel: "Channel | None" = EMPTY,
        **publish_kwargs: "Unpack[PublishKwargs]",
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]:
        if "headers" in publish_kwargs:
            headers = self.headers | (publish_kwargs.pop("headers") or {})
        else:
            headers = self.headers

        correlation_id = (
            publish_kwargs.pop("correlation_id", None)
            or self._outer_config.id_generator()
        )

        publish_kwargs.setdefault("timeout", self.timeout)
        cmd = RabbitPublishCommand(
            message,
            connection=self.connection if connection is EMPTY else connection,
            channel=self.channel if channel is EMPTY else channel,
            routing_key=self.routing(queue=queue, routing_key=routing_key),
            exchange=RabbitExchange.validate(exchange or self.exchange),
            headers=headers,
            correlation_id=correlation_id,
            _publish_type=PublishType.PUBLISH,
            **(self.publish_options | self.message_options | publish_kwargs),  # type: ignore[operator]
        )

        frame: aiormq.abc.ConfirmationFrameType | None = await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=(),
        )
        return frame

    @override
    async def _publish(
        self,
        cmd: Union["RabbitPublishCommand", "PublishCommand"],
        *,
        _extra_middlewares: Iterable["PublisherMiddleware"],
    ) -> None:
        """This method should be called in subscriber flow only."""
        cmd = RabbitPublishCommand.from_cmd(cmd)

        cmd.connection = self.connection
        cmd.channel = self.channel
        cmd.exchange = RabbitExchange.validate(cmd._exchange or self.exchange)

        cmd.destination = self.routing()
        cmd.reply_to = cmd.reply_to or self.reply_to
        cmd.add_headers(self.headers, override=False)

        if cmd.timeout is None:
            cmd.timeout = self.timeout

        cmd.message_options = {**self.message_options, **cmd.message_options}
        cmd.publish_options = {**self.publish_options, **cmd.publish_options}

        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=_extra_middlewares,
        )

    @override
    async def request(
        self,
        message: "AioPikaSendableMessage",
        queue: Union["RabbitQueue", str, None] = None,
        exchange: Union["RabbitExchange", str, None] = None,
        *,
        routing_key: str = "",
        connection: "ConnectionSource | None" = EMPTY,
        channel: "Channel | None" = EMPTY,
        **publish_kwargs: "Unpack[PublishKwargs]",
    ) -> "RabbitMessage":
        if "headers" in publish_kwargs:
            headers = self.headers | (publish_kwargs.pop("headers") or {})
        else:
            headers = self.headers

        correlation_id = (
            publish_kwargs.pop("correlation_id", None)
            or self._outer_config.id_generator()
        )

        publish_kwargs.setdefault("timeout", self.timeout)
        cmd = RabbitPublishCommand(
            message,
            connection=self.connection if connection is EMPTY else connection,
            channel=self.channel if channel is EMPTY else channel,
            routing_key=self.routing(queue=queue, routing_key=routing_key),
            exchange=RabbitExchange.validate(exchange or self.exchange),
            correlation_id=correlation_id,
            headers=headers,
            _publish_type=PublishType.PUBLISH,
            **(self.publish_options | self.message_options | publish_kwargs),  # type: ignore[operator]
        )

        msg: RabbitMessage = await self._basic_request(
            cmd,
            producer=self._outer_config.producer,
        )
        return msg
