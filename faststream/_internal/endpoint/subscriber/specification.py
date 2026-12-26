from abc import abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from typing_extensions import (
    TypeVar as TypeVar313,
)

from faststream._internal.configs import BrokerConfig, SubscriberSpecificationConfig
from faststream._internal.endpoint.specification import EndpointSpecification
from faststream.exceptions import SetupError
from faststream.specification.asyncapi.message import (
    parse_handler_params,
    parse_handler_response,
)
from faststream.specification.asyncapi.utils import schemas_equal, to_camelcase

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber.call_item import (
        CallsCollection,
    )
    from faststream.specification.asyncapi.message import ReplyPayloads
    from faststream.specification.schema import SubscriberSpec
    from faststream.specification.schema.bindings import MessageBinding


T_SpecificationConfig = TypeVar313(
    "T_SpecificationConfig",
    bound=SubscriberSpecificationConfig,
    default=SubscriberSpecificationConfig,
)
T_BrokerConfig = TypeVar313("T_BrokerConfig", bound=BrokerConfig, default=BrokerConfig)


@dataclass(frozen=True, slots=True)
class ReplyDestination:
    """How the request message carries the reply address."""

    header: str | None = None
    request_bindings: "MessageBinding | None" = None


class SubscriberSpecification(
    EndpointSpecification[T_BrokerConfig, T_SpecificationConfig],
):
    __slots__ = ("calls",)

    def __init__(
        self,
        _outer_config: "T_BrokerConfig",
        specification_config: "T_SpecificationConfig",
        calls: "CallsCollection[Any, Any]",
    ) -> None:
        super().__init__(_outer_config, specification_config)
        self.calls = calls

    @property
    def description(self) -> str | None:
        return self.config.description_ or self.calls.description

    @property
    def call_name(self) -> str:
        return self.calls.name or "Subscriber"

    @property
    def reply_destination(self) -> ReplyDestination | None:
        """A native reply address by default, or None for unsupported transports."""
        return ReplyDestination()

    def _channel_key(self, address: str, *, split: bool) -> str:
        """The key one address's channel goes under.

        A `title` names one channel, so `split` prefixes it with the address to
        keep several of them unique.
        """
        if not self.config.title_:
            return f"{address}:{self.call_name}"

        return f"{self.config.title_}:{address}" if split else self.config.title_

    def get_payloads(self) -> list[tuple["dict[str, Any]", str]]:
        payloads: list[tuple[dict[str, Any], str]] = []

        call_name = self.call_name

        for h in self.calls:
            if h.dependant is None:
                msg = "You should setup `Handler` at first."
                raise SetupError(msg)

            body = parse_handler_params(
                h.dependant,
                prefix=f"{self.config.title_ or call_name}:Message",
            )
            payloads.append((body, to_camelcase(h.name)))

        if not self.calls:
            payloads.append(
                (
                    {
                        "title": f"{self.config.title_ or call_name}:Message:Payload",
                    },
                    to_camelcase(call_name),
                ),
            )

        return payloads

    def get_reply_payloads(self) -> "ReplyPayloads":
        """Group distinct reply schemas by the media type of each handler."""
        groups: ReplyPayloads = {}
        for item in self.calls:
            call = item.dependant
            if call is None:
                msg = "You should setup `Handler` at first."
                raise SetupError(msg)

            payload, content_type = parse_handler_response(call)
            if self._outer_config.broker_codec is not None:
                content_type = None
            payloads = groups.setdefault(content_type, [])
            if not any(schemas_equal(payload, existing) for existing in payloads):
                payloads.append(payload)
        return groups

    @property
    @abstractmethod
    def channel_labels(self) -> list[str]:
        """The label each of this endpoint's channels is keyed by, one per channel.

        Usually the address, but not always: MQTT keeps the `$share/` prefix its
        address drops, and RabbitMQ names a queue and an exchange rather than the
        routing key a message travels by.
        """
        raise NotImplementedError

    @property
    def name(self) -> str:
        """The key of the first channel this endpoint names."""
        labels = self.channel_labels
        return self._channel_key(labels[0], split=len(labels) > 1)

    @abstractmethod
    def get_schema(self) -> dict[str, "SubscriberSpec"]:
        raise NotImplementedError
