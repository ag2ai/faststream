import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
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
from faststream.kafka.helpers import AdminService
from faststream.kafka.publisher.driver import AioKafkaDriver
from faststream.kafka.publisher.producer import (
    AioKafkaFastProducer,
    FakeAioKafkaFastProducer,
)
from faststream.kafka.schemas.params import ConsumerConnectionParams
from faststream.middlewares import AckPolicy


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


@dataclass(kw_only=True)
class KafkaBrokerConfig(BrokerConfig):
    producer: "AioKafkaFastProducer" = field(default_factory=FakeAioKafkaFastProducer)
    builder: Callable[..., aiokafka.AIOKafkaConsumer] = lambda: None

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

        if self.ack_policy is AckPolicy.REJECT_ON_ERROR:
            # up to the `KafkaBroker(...)` or `KafkaRouter(...)` call that set it
            warn_reject_on_error(stacklevel=4)

    @property
    def admin_client(self) -> "aiokafka.admin.client.AIOKafkaAdminClient":
        return self.admin.client

    async def connect(self, **connection_kwargs: Any) -> "None":
        # In consumer-only mode the broker neither produces messages nor needs
        # admin permissions, so skip creating those clients to allow callers
        # to use credentials scoped to read-only ACLs.
        if not self.consumer_only:
            producer = AioKafkaDriver(**connection_kwargs)
            await self.producer.connect(
                producer,
                serializer=self.fd_config._serializer,
                codec=self.broker_codec or DefaultCodec(),
                key_serializer=connection_kwargs.get("key_serializer"),
            )
            await self.admin.connect(**connection_kwargs)

        consumer_options, _ = filter_by_dict(
            ConsumerConnectionParams,
            connection_kwargs,
        )
        # client_rack is consumer-only, so it is not part of connection_kwargs
        # (which is also used to build the producer); inject it here when set.
        if self.client_rack is not None:
            consumer_options["client_rack"] = self.client_rack
        self.builder = partial(aiokafka.AIOKafkaConsumer, **consumer_options)

    async def disconnect(self) -> "None":
        await self.admin.disconnect()

        if not self.consumer_only:
            await self.producer.disconnect()


def warn_reject_on_error(stacklevel: int) -> None:
    """Warn the caller `stacklevel` frames up: Kafka has nothing to reject with."""
    warnings.warn(
        "AckPolicy.REJECT_ON_ERROR has the same effect as AckPolicy.ACK. "
        "Consider using ACK for clarity.",
        UserWarning,
        stacklevel=stacklevel + 1,
    )
