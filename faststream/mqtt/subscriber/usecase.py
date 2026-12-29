import warnings
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Literal, Optional, Union, cast

import anyio
import zmqtt
from typing_extensions import overload, override

from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    LoopBasedConsumeManager,
)
from faststream._internal.endpoint.subscriber.utils import default_filter, weak_method
from faststream._internal.endpoint.utils import process_msg
from faststream._internal.types import P_HandlerParams, T_HandlerReturn
from faststream.middlewares import AckPolicy
from faststream.mqtt.call_wrapper import MqttHandlerCallWrapper
from faststream.mqtt.parser import MQTTBaseParser, MQTTVersion, parser_for
from faststream.mqtt.publisher.fake import MQTTFakePublisher

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.types import CustomCallable, Filter
    from faststream._internal.utils.path import Address
    from faststream.message import StreamMessage
    from faststream.mqtt.broker.config import MQTTBrokerConfig
    from faststream.mqtt.message import MQTTMessage
    from faststream.mqtt.subscriber.config import MQTTSubscriberConfig


class MQTTSubscriber(
    SubscriberUsecase[zmqtt.Message, "StreamMessage[Any]", "MQTTBrokerConfig"],
):
    """Base class for all MQTT subscribers."""

    __slots__ = (
        "_address",
        "_qos",
        "_shared",
        "_subscription",
        "last_unsubscribe_result",
    )

    _call_wrapper_class = MqttHandlerCallWrapper
    consume_manager: LoopBasedConsumeManager[zmqtt.Message]

    def __init__(
        self,
        config: "MQTTSubscriberConfig",
        specification: "SubscriberSpecification[MQTTBrokerConfig, Any]",
        calls: "CallsCollection[zmqtt.Message]",
    ) -> None:
        self._address = config.address
        # version may not be available yet when subscriber is created on a router
        # before include_router is called; default to V5 and re-resolve in start().
        parser = self._make_parser(config._outer_config)
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)
        self._shared = config.shared
        self._qos = config.qos
        self._subscription: zmqtt.Subscription | None = None
        self.last_unsubscribe_result: zmqtt.UnsubscribeResult | None = None

        if config.ack_policy is AckPolicy.NACK_ON_ERROR:
            warnings.warn(
                "MQTT has no nack primitive; with NACK_ON_ERROR, "
                "on error QoS 1/2 messages will not be acknowledged "
                "and the broker will redeliver them.",
                RuntimeWarning,
                stacklevel=3,
            )

    @overload
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]": ...

    @overload
    def __call__(
        self,
        func: None = None,
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> Callable[
        [Callable[P_HandlerParams, T_HandlerReturn]],
        "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
    ]: ...

    @override
    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn] | None = None,
        *,
        filter: "Filter[Any]" = default_filter,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        dependencies: Sequence["Dependant"] = (),
    ) -> Union[
        "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        Callable[
            [Callable[P_HandlerParams, T_HandlerReturn]],
            "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]",
        ],
    ]:
        # The base builds the wrapper from `_call_wrapper_class`; this only narrows the name
        return cast(
            "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn] | Callable["
            "[Callable[P_HandlerParams, T_HandlerReturn]], "
            "MqttHandlerCallWrapper[P_HandlerParams, T_HandlerReturn]]",
            super().__call__(
                func,
                filter=filter,
                parser=parser,
                decoder=decoder,
                dependencies=dependencies,
            ),
        )

    def _build_parser(self) -> MQTTBaseParser:
        return self._make_parser(self._outer_config)

    def _make_parser(self, outer_config: "MQTTBrokerConfig") -> MQTTBaseParser:
        version: MQTTVersion | Literal["unset"] = outer_config.version
        if version == "unset":
            # Declared on a Router, before a Broker composes its version in.
            version = "5.0"
        prefix = getattr(outer_config, "prefix", "")
        return parser_for(version)(path_regex=self._address.add_prefix(prefix).regex)

    @property
    def address(self) -> "Address":
        """The topic this Subscriber was declared with, and its Broker address."""
        return self._address.add_prefix(self._outer_config.prefix)

    @property
    def topic(self) -> str:
        full = self.address.broker_address
        return f"$share/{self._shared}/{full}" if self._shared else full

    def _make_response_publisher(
        self,
        message: "StreamMessage[Any]",
    ) -> Sequence["PublisherProto"]:
        return (
            MQTTFakePublisher(
                producer=self._outer_config.producer,
                topic=message.reply_to,
            ),
        )

    @staticmethod
    def build_log_context(
        message: "StreamMessage[zmqtt.Message] | None",
        topic: str = "",
    ) -> dict[str, str]:
        return {
            "topic": topic,
            "message_id": getattr(message, "message_id", ""),
        }

    def get_log_context(
        self,
        message: "StreamMessage[zmqtt.Message] | None",
    ) -> dict[str, str]:
        return self.build_log_context(message=message, topic=self.topic)

    @override
    async def start(self) -> None:
        # Re-resolve the parser now that _outer_config is fully composed
        # (i.e. include_router has been called and the broker's MQTTBrokerConfig
        # is reachable through the config chain).
        parser = self._build_parser()
        self._parser = parser.parse_message
        self._decoder = parser.decode_message

        await super().start()

        if self.calls:
            await self._create_subscription()

        self._post_start()

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return LoopBasedConsumeManager(
            fetch_funcs=(weak_method(self._fetch_for_consume),),
            consume_func=self.consume_dispatcher.dispatch,
            tasks_supervisor=self.tasks_supervisor,
            restart_on_failure=False,
        )

    @override
    async def _stop_receiving(self) -> None:
        if self._subscription is not None:
            self.last_unsubscribe_result = None
            with suppress(Exception):
                self.last_unsubscribe_result = await self._subscription.stop()

    @override
    async def _close_transport(self) -> None:
        self._subscription = None

    async def _create_subscription(self) -> None:
        auto_ack = self.ack_policy is AckPolicy.ACK_FIRST
        self._subscription = self._outer_config.client.subscribe(
            self.topic,
            qos=zmqtt.QoS(self._qos),
            auto_ack=auto_ack,
        )
        await self._subscription.start()

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "MQTTMessage | None":
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )

        if self._subscription is None:
            auto_ack = self.ack_policy is AckPolicy.ACK_FIRST
            self._subscription = self._outer_config.client.subscribe(
                self.topic,
                qos=zmqtt.QoS(self._qos),
                auto_ack=auto_ack,
            )
            await self._subscription.start()

        async_parser, async_decoder = self._get_parser_and_decoder()

        raw_msg: zmqtt.Message | None = None
        with anyio.move_on_after(timeout):
            raw_msg = await self._subscription.get_message()

        context = self._outer_config.context
        msg: MQTTMessage | None = await process_msg(  # type: ignore[assignment]
            msg=raw_msg,
            middlewares=(m(raw_msg, context=context) for m in self._broker_middlewares),
            parser=async_parser,
            decoder=async_decoder,
        )
        return msg

    @override
    async def __aiter__(self) -> AsyncIterator["MQTTMessage"]:
        if self._subscription is None:
            await self._create_subscription()

        assert self._subscription is not None
        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()
        async for raw_msg in self._subscription:
            yield cast(
                "MQTTMessage",
                await process_msg(
                    msg=raw_msg,
                    middlewares=(
                        m(raw_msg, context=context) for m in self._broker_middlewares
                    ),
                    parser=async_parser,
                    decoder=async_decoder,
                ),
            )

    async def _fetch_for_consume(self) -> tuple[zmqtt.Message, ...]:
        assert self._subscription is not None
        with self.consume_manager.shutdown_cancel_scope():
            return (await anext(self._subscription),)
        return ()
