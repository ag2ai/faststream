from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.subscriber import (
    ReplyDestination,
    SubscriberSpecification,
)
from faststream.mqtt.broker.config import MQTTBrokerConfig
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, SubscriberSpec
from faststream.specification.schema.bindings import (
    ChannelBinding,
    MessageBinding,
    OperationBinding,
    mqtt as mqtt_bindings,
)

from .config import MQTTSubscriberSpecificationConfig

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection


class MQTTSubscriberSpecification(
    SubscriberSpecification[MQTTBrokerConfig, MQTTSubscriberSpecificationConfig],
):
    __slots__ = ()

    def __init__(
        self,
        _outer_config: "MQTTBrokerConfig",
        specification_config: "MQTTSubscriberSpecificationConfig",
        calls: "CallsCollection[Any]",
    ) -> None:
        super().__init__(_outer_config, specification_config, calls)

    @property
    def reply_destination(self) -> ReplyDestination | None:
        if self._outer_config.version == "3.1.1":
            return None

        description = self.config.reply_address_description
        if description is None:
            return ReplyDestination()

        return ReplyDestination(
            request_bindings=MessageBinding(
                mqtt=mqtt_bindings.MessageBinding(
                    responseTopic={"type": "string", "description": description},
                ),
            ),
        )

    @property
    def address(self) -> str:
        """The topic a message actually arrives on.

        A shared subscription is asked for by prefixing the topic with
        `$share/<group>/`, but no message ever carries that prefix in its topic, so
        the address does not either. The channel name and the MQTT channel binding
        both keep it, which is where the group stays visible.
        """
        return self.config.address.add_prefix(self._outer_config.prefix).template

    @property
    def topic(self) -> str:
        if self.config.shared:
            return f"$share/{self.config.shared}/{self.address}"
        return self.address

    @property
    def channel_labels(self) -> list[str]:
        return [self.topic]

    def get_schema(self) -> dict[str, SubscriberSpec]:
        payloads = self.get_payloads()

        return {
            self.name: SubscriberSpec(
                address=self.address,
                description=self.description,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload=resolve_payloads(payloads),
                    ),
                    bindings=OperationBinding(
                        mqtt=mqtt_bindings.OperationBinding(
                            qos=self.config.qos,
                        ),
                    ),
                ),
                bindings=ChannelBinding(
                    mqtt=mqtt_bindings.ChannelBinding(
                        topic=self.topic,
                        qos=self.config.qos,
                    ),
                ),
            ),
        }
