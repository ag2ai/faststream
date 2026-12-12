from faststream._internal.endpoint.publisher import PublisherSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import Message, Operation, PublisherSpec
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.config import Destination, message_topic
from faststream.zmq.publisher.config import ZMQPublisherSpecificationConfig
from faststream.zmq.specification import describe_route


class ZMQPublisherSpecification(
    PublisherSpecification[ZMQBrokerConfig, ZMQPublisherSpecificationConfig]
):
    __slots__ = ()

    @property
    def topic(self) -> str:
        return message_topic(self.destination)

    @property
    def destination(self) -> Destination:
        return self.config.endpoint.destination(self._outer_config.prefix)

    @property
    def name(self) -> str:
        return self.config.title_ or f"{self.destination}:Publisher"

    def get_schema(self) -> dict[str, PublisherSpec]:
        self._outer_config.configure_endpoint(
            self.config.endpoint, role="publisher", prefix=self._outer_config.prefix
        )
        route = self._outer_config.route(self.destination)
        return {
            self.name: PublisherSpec(
                address=self.topic,
                server_urls=[route.endpoint],
                bindings=None,
                description=describe_route(
                    self.config.description_, route, publisher=True
                ),
                operation=Operation(
                    bindings=None,
                    message=Message(
                        title=f"{self.name}:Message",
                        correlation_id_location=None,
                        payload=resolve_payloads(self.get_payloads(), "Publisher"),
                    ),
                ),
            )
        }
