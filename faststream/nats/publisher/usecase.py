from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, Optional, Union, cast

from typing_extensions import overload, override

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream._internal.types import P_HandlerParams, T_HandlerReturn
from faststream._internal.utils.path import Address
from faststream.nats.call_wrapper import NatsCallAssertions, NatsHandlerCallWrapper
from faststream.nats.response import NatsPublishCommand
from faststream.nats.schemas.js_stream import NATS_ADDRESS_SYNTAX
from faststream.response.publish_type import PublishType

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.producer import ProducerProto
    from faststream._internal.types import PublisherMiddleware
    from faststream.nats.configs import NatsBrokerConfig
    from faststream.nats.message import NatsMessage
    from faststream.nats.schemas import PubAck
    from faststream.response.response import PublishCommand

    from .config import NatsPublisherConfig


class LogicPublisher(NatsCallAssertions, PublisherUsecase["NatsBrokerConfig"]):
    """A class to represent a NATS publisher."""

    __slots__ = (
        "_subject",
        "headers",
        "reply_to",
        "stream",
        "timeout",
    )

    _outer_config: "NatsBrokerConfig"
    _call_wrapper_class = NatsHandlerCallWrapper

    def __init__(
        self,
        config: "NatsPublisherConfig",
        specification: "PublisherSpecification[Any, Any]",
    ) -> None:
        """Initialize NATS publisher object."""
        super().__init__(config, specification)

        self._subject = config.subject
        self.stream = config.stream
        self.timeout = config.timeout or 0.5
        self.headers = config.headers or {}
        self.reply_to = config.reply_to
        self.msg_ttl = config.msg_ttl

    @override
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
    ) -> "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]":
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "NatsHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
            super().__call__(func),
        )

    @property
    def subject(self) -> "Address":
        """The subject this Publisher was declared with, and its Broker address."""
        return Address(self._subject, NATS_ADDRESS_SYNTAX).add_prefix(
            self._outer_config.prefix,
        )

    @overload
    async def publish(
        self,
        message: "SendableMessage",
        subject: str = "",
        headers: dict[str, str] | None = None,
        reply_to: str = "",
        correlation_id: str | None = None,
        stream: None = None,
        timeout: float | None = None,
        msg_ttl: float | None = None,
    ) -> None: ...

    @overload
    async def publish(
        self,
        message: "SendableMessage",
        subject: str = "",
        headers: dict[str, str] | None = None,
        reply_to: str = "",
        correlation_id: str | None = None,
        stream: str | None = None,
        timeout: float | None = None,
        msg_ttl: float | None = None,
    ) -> "PubAck": ...

    @override
    async def publish(
        self,
        message: "SendableMessage",
        subject: str = "",
        headers: dict[str, str] | None = None,
        reply_to: str = "",
        correlation_id: str | None = None,
        stream: str | None = None,
        timeout: float | None = None,
        msg_ttl: float | None = None,
    ) -> Optional["PubAck"]:
        """Publish message directly.

        Args:
            message:
                Message body to send.
                Can be any encodable object (native python types or `pydantic.BaseModel`).
            subject:
                NATS subject to send message.
            headers:
                Message headers to store metainformation.
                **content-type** and **correlation_id** will be set automatically by framework anyway.
            reply_to:
                NATS subject name to send response.
            correlation_id:
                Manual message **correlation_id** setter.
                **correlation_id** is a useful option to trace messages.
            stream:
                This option validates that the target subject is in presented stream.
                Can be omitted without any effect if you doesn't want PubAck frame.
            timeout:
                Timeout to send message to NATS.
            msg_ttl:
                Per-message TTL in seconds.
                It works correctly only with JetStream.

        Returns:
            `None` if you publishes a regular message.
            `faststream.nats.PubAck` if you publishes a message to stream.
        """
        cmd = NatsPublishCommand(
            message,
            subject=subject or self.subject.template,
            headers=self.headers | (headers or {}),
            reply_to=reply_to or self.reply_to,
            correlation_id=correlation_id or self._outer_config.id_generator(),
            stream=stream or getattr(self.stream, "name", None),
            timeout=timeout or self.timeout,
            _publish_type=PublishType.PUBLISH,
            msg_ttl=msg_ttl or self.msg_ttl,
        )

        response: PubAck | None
        if cmd.stream:
            response = cast(
                "PubAck",
                await self._basic_publish(
                    cmd,
                    producer=self._outer_config.js_producer,
                    _extra_middlewares=(),
                ),
            )
        else:
            response = await self._basic_publish(
                cmd,
                producer=self._outer_config.producer,
                _extra_middlewares=(),
            )

        return response

    @override
    async def _publish(
        self,
        cmd: Union["PublishCommand", "NatsPublishCommand"],
        *,
        _extra_middlewares: Iterable["PublisherMiddleware"],
    ) -> None:
        """This method should be called in subscriber flow only."""
        cmd = NatsPublishCommand.from_cmd(cmd)

        cmd.destination = self.subject.template
        cmd.add_headers(self.headers, override=False)
        cmd.reply_to = cmd.reply_to or self.reply_to

        if self.stream:
            cmd.stream = self.stream.name
            cmd.timeout = self.timeout

        if cmd.stream:
            producer: ProducerProto[Any] = self._outer_config.js_producer
        else:
            producer = self._outer_config.producer

        await self._basic_publish(
            cmd,
            producer=producer,
            _extra_middlewares=_extra_middlewares,
        )

    @override
    async def request(
        self,
        message: "SendableMessage",
        subject: str = "",
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
        stream: str | None = None,
        timeout: float = 0.5,
        msg_ttl: float | None = None,
    ) -> "NatsMessage":
        """Make a synchronous request to outer subscriber.

        If out subscriber listens subject by stream, you should setup the same **stream** explicitly.
        Another way you will reseave confirmation frame as a response.

        Args:
            message:
                Message body to send.
                Can be any encodable object (native python types or `pydantic.BaseModel`).
            subject:
                NATS subject to send message.
            headers:
                Message headers to store metainformation.
                **content-type** and **correlation_id** will be set automatically by framework anyway.
            correlation_id:
                Manual message **correlation_id** setter.
                **correlation_id** is a useful option to trace messages.
            stream:
                This allows to make RPC calls over JetStream subjects.
            timeout:
                Timeout to send message to NATS.
            msg_ttl:
                Per-message TTL in seconds.
                It works correctly only with JetStream.

        Returns:
            `faststream.nats.message.NatsMessage` object as an outer subscriber response.
        """
        cmd = NatsPublishCommand(
            message=message,
            subject=subject or self.subject.template,
            headers=self.headers | (headers or {}),
            timeout=timeout or self.timeout,
            correlation_id=correlation_id or self._outer_config.id_generator(),
            stream=stream or getattr(self.stream, "name", None),
            _publish_type=PublishType.REQUEST,
            msg_ttl=msg_ttl or self.msg_ttl,
        )

        if cmd.stream:
            producer: ProducerProto[Any] = self._outer_config.js_producer
        else:
            producer = self._outer_config.producer

        msg: NatsMessage = await self._basic_request(cmd, producer=producer)
        return msg
