from collections.abc import Iterator
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

from faststream._internal.configs import (
    BrokerConfig,
    ConfigComposition,
    UnderlyingDriverAnnotation,
    UnderlyingDriverAnnotations,
)
from faststream._internal.constants import EMPTY
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import SetupError
from faststream.rabbit.connection import Connection, ConnectionPool
from faststream.rabbit.helpers.channel_manager import FakeChannelManager
from faststream.rabbit.helpers.declarer import FakeRabbitDeclarer
from faststream.rabbit.publisher.producer import FakeAioPikaFastProducer

if TYPE_CHECKING:
    from aio_pika import RobustConnection

    from faststream.rabbit.connection import ConnectionSource
    from faststream.rabbit.helpers import ChannelManager, RabbitDeclarer
    from faststream.rabbit.publisher.producer import AioPikaFastProducer


def _context_annotations_factory() -> UnderlyingDriverAnnotations:
    # `annotations` reaches this module through the broker, so the
    # objects a row needs only exist once the package is built.
    from aio_pika.robust_channel import RobustChannel  # ruff: ignore[import-outside-top-level]
    from aio_pika.robust_connection import RobustConnection  # ruff: ignore[import-outside-top-level]

    from faststream.rabbit import annotations  # ruff: ignore[import-outside-top-level]
    from faststream.rabbit.broker.broker import (  # ruff: ignore[import-outside-top-level]
        RabbitBroker as RabbitBrokerDriver,
    )
    from faststream.rabbit.message import (  # ruff: ignore[import-outside-top-level]
        RabbitMessage as RabbitMessageDriver,
    )
    from faststream.rabbit.publisher.producer import AioPikaFastProducer  # ruff: ignore[import-outside-top-level]

    return MappingProxyType(
        {
            RobustConnection: UnderlyingDriverAnnotation(
                type_hint=annotations.Connection,
                module="faststream.rabbit.annotations",
                name="Connection",
            ),
            RobustChannel: UnderlyingDriverAnnotation(
                type_hint=annotations.Channel,
                module="faststream.rabbit.annotations",
                name="Channel",
            ),
            RabbitBrokerDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.RabbitBroker,
                module="faststream.rabbit.annotations",
                name="RabbitBroker",
            ),
            RabbitMessageDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.RabbitMessage,
                module="faststream.rabbit.annotations",
                name="RabbitMessage",
            ),
            AioPikaFastProducer: UnderlyingDriverAnnotation(
                type_hint=annotations.RabbitProducer,
                module="faststream.rabbit.annotations",
                name="RabbitProducer",
            ),
        },
    )


@dataclass(kw_only=True)
class RabbitBrokerConfig(BrokerConfig["AioPikaFastProducer"]):
    channel_manager: "ChannelManager" = field(default_factory=FakeChannelManager)
    declarer: "RabbitDeclarer" = field(default_factory=FakeRabbitDeclarer)
    producer: "AioPikaFastProducer" = field(default_factory=FakeAioPikaFastProducer)

    connection: "ConnectionPool | None" = None
    publisher_connection: "ConnectionSource | None" = None
    subscriber_connection: Connection | ConnectionPool | None = None
    virtual_host: str = ""
    app_id: str | None = None

    default_driver_annotations: UnderlyingDriverAnnotations = field(
        default_factory=_context_annotations_factory,
    )

    def __post_init__(self) -> None:
        super().__post_init__()
        validate_subscriber_connection(self.subscriber_connection)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(id: {id(self)})"

    def connect(self, connection: "RobustConnection | None") -> None:
        if connection is not None:
            self.channel_manager.connect(connection)
        self.producer.connect(
            serializer=self.fd_config._serializer,
            codec=self.broker_codec or DefaultCodec(),
        )

    def disconnect(self) -> None:
        self.channel_manager.disconnect()
        self.declarer.disconnect()
        self.producer.disconnect()


def validate_subscriber_connection(
    connection: Connection | ConnectionPool | None,
) -> None:
    if (
        connection is not EMPTY
        and connection is not None
        and not isinstance(connection, (Connection, ConnectionPool))
    ):
        msg = "RabbitMQ subscribers require a Connection or ConnectionPool. External providers are only supported for publishing. See https://faststream.ag2.ai/latest/rabbit/connection/#choosing-a-connection"
        raise SetupError(msg)


def connection_defaults(
    config: RabbitBrokerConfig | ConfigComposition,
    layers: list[tuple[ConfigComposition, object]] | None = None,
) -> Iterator[RabbitBrokerConfig]:
    """Walk nested routers from the innermost endpoint to the broker."""
    if isinstance(config, RabbitBrokerConfig):
        yield config
    else:
        if layers is not None:
            layers.append((config, config.configs))
        for item in reversed(config.configs):
            if isinstance(item, (RabbitBrokerConfig, ConfigComposition)):
                yield from connection_defaults(item, layers)


class PublisherConnection:
    __slots__ = ("_layers", "_source")

    def __init__(self, source: "ConnectionSource | None") -> None:
        self._source = source
        self._layers: list[tuple[ConfigComposition, object]] = []

    def resolve(self, config: RabbitBrokerConfig) -> "ConnectionSource | None":
        # Including or moving a router replaces its immutable configs tuple.
        for layer, snapshot in self._layers:
            if layer.configs is not snapshot:
                self._source = EMPTY
                break
        if self._source is EMPTY:
            self._layers.clear()
            self._source = None
            for item in connection_defaults(config, self._layers):
                if item.publisher_connection is not EMPTY:
                    self._source = item.publisher_connection
                    break
        return self._source
