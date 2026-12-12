from faststream._internal.endpoint.subscriber import SubscriberSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, SubscriberSpec
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.config import Destination, message_topic
from faststream.zmq.specification import describe_route
from faststream.zmq.subscriber.config import ZMQSubscriberSpecificationConfig


class ZMQSubscriberSpecification(
    SubscriberSpecification[ZMQBrokerConfig, ZMQSubscriberSpecificationConfig]
):
    __slots__ = ()

    @property
    def topic(self) -> str:
        return message_topic(self.destination)

    @property
    def destination(self) -> Destination:
        return self.config.endpoint.destination(self._outer_config.prefix)

    @property
    def channel_labels(self) -> list[str]:
        return [str(self.destination)]

    def get_schema(self) -> dict[str, SubscriberSpec]:
        self._outer_config.configure_endpoint(
            self.config.endpoint, role="subscriber", prefix=self._outer_config.prefix
        )
        route = self._outer_config.route(self.destination)
        return {
            self.name: SubscriberSpec(
                address=self.topic,
                server_urls=[route.endpoint],
                bindings=None,
                description=describe_route(self.description, route, publisher=False),
                operation=Operation(
                    bindings=None,
                    message=Message(
                        title=f"{self.name}:Message",
                        correlation_id_location=None,
                        payload=resolve_payloads(self.get_payloads()),
                    ),
                ),
            )
        }
