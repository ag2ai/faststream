from collections.abc import Callable
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

import aiokafka

from faststream.__about__ import SERVICE_NAME
from faststream._internal.configs import (
    BrokerConfig,
    UnderlyingDriverAnnotation,
    UnderlyingDriverAnnotations,
)
from faststream._internal.parser import DefaultCodec
from faststream._internal.utils.data import filter_by_dict
from faststream.exceptions import IncorrectState
from faststream.kafka._compat import filter_versioned_params
from faststream.kafka.helpers import AdminService
from faststream.kafka.publisher.driver import AioKafkaDriver
from faststream.kafka.publisher.producer import (
    AioKafkaFastProducer,
    FakeAioKafkaFastProducer,
)
from faststream.kafka.schemas.params import ConsumerCommonParams, ConsumerConnectionParams


def _context_annotations_factory() -> UnderlyingDriverAnnotations:
    # `annotations` reaches this module through the broker, so the
    # objects a row needs only exist once the package is built.
    from aiokafka.consumer.consumer import AIOKafkaConsumer  # ruff: ignore[import-outside-top-level]

    from faststream.kafka import annotations  # ruff: ignore[import-outside-top-level]
    from faststream.kafka.broker.broker import (  # ruff: ignore[import-outside-top-level]
        KafkaBroker as KafkaBrokerDriver,
    )
    from faststream.kafka.message import (  # ruff: ignore[import-outside-top-level]
        KafkaMessage as KafkaMessageDriver,
    )
    from faststream.kafka.publisher.producer import AioKafkaFastProducer  # ruff: ignore[import-outside-top-level]

    return MappingProxyType(
        {
            AIOKafkaConsumer: UnderlyingDriverAnnotation(
                type_hint=annotations.Consumer,
                module="faststream.kafka.annotations",
                name="Consumer",
            ),
            KafkaBrokerDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.KafkaBroker,
                module="faststream.kafka.annotations",
                name="KafkaBroker",
            ),
            KafkaMessageDriver: UnderlyingDriverAnnotation(
                type_hint=annotations.KafkaMessage,
                module="faststream.kafka.annotations",
                name="KafkaMessage",
            ),
            AioKafkaFastProducer: UnderlyingDriverAnnotation(
                type_hint=annotations.KafkaProducer,
                module="faststream.kafka.annotations",
                name="KafkaProducer",
            ),
        },
    )


class ConsumerBuilder:
    __slots__ = ("_config",)

    def __init__(self, *, config: dict[str, Any], client_rack: str | None) -> None:
        self._config, _ = filter_by_dict(ConsumerConnectionParams, config)

        if client_rack is not None:
            self._config["client_rack"] = client_rack

    def __call__(self, *topics: str, **kwargs: Any) -> aiokafka.AIOKafkaConsumer:
        if "bootstrap_servers" not in self._config:
            msg = "Consumer is not configured. Attach the router to a KafkaBroker first."
            raise IncorrectState(msg)

        common_config, extra_config = filter_by_dict(
            ConsumerCommonParams, {**self._config, **kwargs}
        )
        return aiokafka.AIOKafkaConsumer(
            *topics,
            **common_config,
            **filter_versioned_params(extra_config, consumer=True),
        )


@dataclass(kw_only=True)
class KafkaBrokerConfig(BrokerConfig[AioKafkaFastProducer]):
    producer: "AioKafkaFastProducer" = field(default_factory=FakeAioKafkaFastProducer)
    connection_config: dict[str, Any] = field(default_factory=dict, repr=False)
    consumer_builder: Callable[..., aiokafka.AIOKafkaConsumer] = field(init=False)

    client_id: str | None = SERVICE_NAME
    client_rack: str | None = None
    consumer_only: bool = False
    allow_auto_create_topics: bool = True
    admin: AdminService = field(default_factory=AdminService)

    default_driver_annotations: UnderlyingDriverAnnotations = field(
        default_factory=_context_annotations_factory,
    )

    def __post_init__(self) -> None:
        super().__post_init__()

        self._setup_consumer_builder()

    def _setup_consumer_builder(self) -> None:
        self.consumer_builder = ConsumerBuilder(
            config=self.connection_config, client_rack=self.client_rack
        )

    @property
    def admin_client(self) -> "aiokafka.admin.client.AIOKafkaAdminClient":
        return self.admin.client

    async def connect(self, **connection_kwargs: Any) -> "None":
        connection_kwargs = connection_kwargs or self.connection_config

        # In consumer-only mode the broker neither produces messages nor needs
        # admin permissions, so skip creating those clients to allow callers
        # to use credentials scoped to read-only ACLs.
        if not self.consumer_only:
            producer = AioKafkaDriver(
                **filter_versioned_params(connection_kwargs, consumer=False)
            )
            await self.producer.connect(
                producer,
                serializer=self.fd_config._serializer,
                codec=self.broker_codec or DefaultCodec(),
                key_serializer=connection_kwargs.get("key_serializer"),
            )
            await self.admin.connect(**connection_kwargs)

        self.connection_config = connection_kwargs
        self._setup_consumer_builder()

    async def disconnect(self) -> "None":
        try:
            await self.admin.disconnect()
        finally:
            if not self.consumer_only:
                await self.producer.disconnect()
