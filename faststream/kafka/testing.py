import re
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional, cast, overload
from unittest.mock import AsyncMock, MagicMock

import anyio
from aiokafka import ConsumerRecord
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.kafka import encode_headers
from faststream._internal.kafka.tombstone import (
    Tombstone,
    encode_kafka_batch,
    encode_or_tombstone,
    tombstone_to_none,
)
from faststream._internal.parser import DefaultCodec
from faststream._internal.testing.broker import (
    EnterType,
    TestBroker,
    change_producer,
)
from faststream._internal.types import IdGenerator
from faststream.exceptions import SubscriberNotFound
from faststream.kafka import TopicPartition
from faststream.kafka._constants import NULL_VALUE_SIZE
from faststream.kafka.broker import KafkaBroker
from faststream.kafka.message import KafkaMessage
from faststream.kafka.parser import AioKafkaParser
from faststream.kafka.publisher.producer import AioKafkaFastProducer
from faststream.kafka.publisher.usecase import BatchPublisher
from faststream.kafka.subscriber.usecase import BatchSubscriber
from faststream.message import gen_cor_id
from faststream.middlewares import AckPolicy

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.parser import CodecProto
    from faststream.kafka.publisher.usecase import LogicPublisher
    from faststream.kafka.response import KafkaPublishCommand
    from faststream.kafka.subscriber.usecase import LogicSubscriber

__all__ = ("TestKafkaBroker",)


class TestKafkaBroker(
    TestBroker[KafkaBroker, EnterType],
    broker=KafkaBroker,
):
    """A class to test Kafka brokers."""

    @overload
    def __init__(
        self: "TestKafkaBroker[KafkaBroker]",
        broker: KafkaBroker,
        /,
        *,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestKafkaBroker[tuple[KafkaBroker, ...]]",
        *brokers: KafkaBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: KafkaBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        super().__init__(
            *brokers,
            with_real=with_real,
            connect_only=connect_only,
        )

    @contextmanager
    def _patch_producer(self, broker: KafkaBroker) -> Generator[None, None, None]:
        fake_producer = FakeProducer(broker, self.brokers)

        with ExitStack() as es:
            es.enter_context(
                change_producer(broker.config.broker_config, fake_producer),
            )
            yield

    @staticmethod
    async def _fake_connect(  # type: ignore[override]
        broker: KafkaBroker,
        *args: Any,
        **kwargs: Any,
    ) -> Callable[..., AsyncMock]:
        builder = MagicMock(return_value=FakeConsumer())
        broker.config.broker_config.builder = builder

        return _fake_connection

    def create_publisher_fake_subscriber(
        self,
        broker: KafkaBroker,
        publisher: "LogicPublisher",
    ) -> tuple["LogicSubscriber[Any]", bool]:
        sub: LogicSubscriber[Any] | None = None
        for handler in (s for b in self.brokers for s in b.subscribers):
            handler = cast("LogicSubscriber[Any]", handler)
            if _is_handler_matches(handler, publisher.topic, publisher.partition):
                sub = handler
                break

        if sub is None:
            is_real = False

            topic_name = publisher.topic

            # A fake only records what the publisher sends and has no group to
            # commit with: keep the broker's own ack policy away from it.
            if publisher.partition:
                tp = TopicPartition(
                    topic=topic_name,
                    partition=publisher.partition,
                )
                sub = broker.subscriber(
                    partitions=[tp],
                    batch=isinstance(publisher, BatchPublisher),
                    ack_policy=AckPolicy.ACK_FIRST,
                    persistent=False,
                )
            else:
                sub = broker.subscriber(
                    topic_name,
                    batch=isinstance(publisher, BatchPublisher),
                    ack_policy=AckPolicy.ACK_FIRST,
                    persistent=False,
                )
        else:
            is_real = True

        return sub, is_real


class FakeConsumer:
    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        pass


class FakeProducer(AioKafkaFastProducer):
    """A fake Kafka producer for testing purposes.

    This class extends AioKafkaFastProducer and is used to simulate Kafka message publishing during tests.
    """

    def __init__(
        self,
        broker: KafkaBroker,
        brokers: Sequence[KafkaBroker],
    ) -> None:
        self.broker = broker
        self.brokers = brokers

        default = AioKafkaParser(
            msg_class=KafkaMessage,
            regex=None,
        )

        self._parser = ParserComposition(broker._parser, default.parse_message)
        self._decoder = ParserComposition(broker._decoder, default.decode_message)
        self.codec = broker.config.broker_codec or DefaultCodec()

    @property
    def subscribers(self) -> Iterable["LogicSubscriber[Any]"]:
        return (
            cast("LogicSubscriber[Any]", s) for b in self.brokers for s in b.subscribers
        )

    def __bool__(self) -> bool:
        return True

    @property
    def closed(self) -> bool:
        return False

    @override
    async def publish(self, cmd: "KafkaPublishCommand") -> None:
        """Publish a message to the Kafka broker."""
        incoming = await build_message(
            message=cmd.body,
            topic=cmd.destination,
            key=cmd.key,
            partition=cmd.partition,
            timestamp_ms=cmd.timestamp_ms,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            reply_to=cmd.reply_to,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )

        for handler in _find_handler(
            self.subscribers,
            cmd.destination,
            cmd.partition,
        ):
            msg_to_send = (
                (incoming,) if isinstance(handler, BatchSubscriber) else incoming
            )

            await handler.process_message(msg_to_send)

    @override
    async def request(self, cmd: "KafkaPublishCommand") -> "ConsumerRecord":
        incoming = await build_message(
            message=cmd.body,
            topic=cmd.destination,
            key=cmd.key,
            partition=cmd.partition,
            timestamp_ms=cmd.timestamp_ms,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )

        for handler in _find_handler(
            self.subscribers,
            cmd.destination,
            cmd.partition,
        ):
            msg_to_send = (
                (incoming,) if isinstance(handler, BatchSubscriber) else incoming
            )

            with anyio.fail_after(cmd.timeout):
                return await self._execute_handler(
                    msg_to_send,
                    cmd.destination,
                    handler,
                )

        raise SubscriberNotFound

    @override
    async def publish_batch(
        self,
        cmd: "KafkaPublishCommand",
    ) -> None:
        """Publish a batch of messages to the Kafka broker."""
        serializer = self.broker.config.fd_config._serializer

        encoded, _ = await encode_kafka_batch(
            cmd.batch_bodies, self.codec, serializer, cmd.key_for
        )

        for handler in _find_handler(
            self.subscribers,
            cmd.destination,
            cmd.partition,
        ):
            messages = [
                _build_record(
                    body=body,
                    content_type=content_type,
                    topic=cmd.destination,
                    partition=cmd.partition,
                    timestamp_ms=cmd.timestamp_ms,
                    key=cmd.key_for(message_position),
                    headers=cmd.headers,
                    correlation_id=cmd.correlation_id,
                    reply_to=cmd.reply_to,
                    id_generator=self.broker.config.id_generator,
                )
                for message_position, (body, content_type) in enumerate(encoded)
            ]

            if isinstance(handler, BatchSubscriber):
                await handler.process_message(tuple(messages))

            else:
                for m in messages:
                    await handler.process_message(m)

    async def _execute_handler(
        self,
        msg: Any,
        topic: str,
        handler: "LogicSubscriber[Any]",
    ) -> "ConsumerRecord":
        result = await handler.process_message(msg)

        return await build_message(
            topic=topic,
            message=result.body,
            key=result.get_publish_key() if isinstance(result.body, Tombstone) else None,
            headers=result.headers,
            correlation_id=result.correlation_id,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )


async def build_message(
    message: "SendableMessage",
    topic: str,
    partition: int | None = None,
    timestamp_ms: int | None = None,
    key: bytes | None = None,
    headers: Mapping[str, str | bytes | None] | None = None,
    correlation_id: str | None = None,
    *,
    reply_to: str = "",
    serializer: Optional["SerializerProto"],
    codec: Optional["CodecProto"] = None,
    id_generator: IdGenerator = gen_cor_id,
) -> "ConsumerRecord":
    """Build a Kafka ConsumerRecord for a sendable message."""
    msg, content_type = await encode_or_tombstone(
        message,
        codec or DefaultCodec(),
        serializer,
        key=key,
        none_is_tombstone=key is not None,
    )
    msg = tombstone_to_none(msg)

    k = key or b""

    headers = {
        "content-type": content_type or "",
        "correlation_id": correlation_id or id_generator(),
        **(headers or {}),
    }

    if reply_to:
        headers["reply_to"] = headers.get("reply_to", reply_to)

    return ConsumerRecord(
        value=msg,
        topic=topic,
        partition=partition or 0,
        key=k,
        serialized_key_size=len(k),
        serialized_value_size=NULL_VALUE_SIZE if msg is None else len(msg),
        checksum=0 if msg is None else sum(msg),
        offset=0,
        headers=encode_headers(headers),
        timestamp_type=1,
        timestamp=timestamp_ms or int(datetime.now(timezone.utc).timestamp() * 1000),
    )


def _build_record(
    body: bytes | None,
    content_type: str | None,
    topic: str,
    partition: int | None = None,
    timestamp_ms: int | None = None,
    key: bytes | None = None,
    headers: Mapping[str, str | bytes | None] | None = None,
    correlation_id: str | None = None,
    reply_to: str = "",
    id_generator: IdGenerator = gen_cor_id,
) -> "ConsumerRecord":
    body = tombstone_to_none(body)
    k = key or b""
    h = {
        "content-type": content_type or "",
        "correlation_id": correlation_id or id_generator(),
        **(headers or {}),
    }
    if reply_to:
        h["reply_to"] = h.get("reply_to", reply_to)
    return ConsumerRecord(
        value=body,
        topic=topic,
        partition=partition or 0,
        key=k,
        serialized_key_size=len(k),
        serialized_value_size=-1 if body is None else len(body),
        checksum=0 if body is None else sum(body),
        offset=0,
        headers=encode_headers(h),
        timestamp_type=1,
        timestamp=timestamp_ms or int(datetime.now(timezone.utc).timestamp() * 1000),
    )


def _fake_connection(*args: Any, **kwargs: Any) -> AsyncMock:
    mock = AsyncMock()
    mock.subscribe = MagicMock
    mock.assign = MagicMock
    return mock


def _find_handler(
    subscribers: Iterable["LogicSubscriber[Any]"],
    topic: str,
    partition: int | None,
) -> Generator["LogicSubscriber[Any]", None, None]:
    published_groups = set()
    for handler in subscribers:  # pragma: no branch
        if _is_handler_matches(handler, topic, partition):
            if handler.group_id:
                if handler.group_id in published_groups:
                    continue
                else:
                    published_groups.add(handler.group_id)
            yield handler


def _is_handler_matches(
    handler: "LogicSubscriber[Any]",
    topic: str,
    partition: int | None,
) -> bool:
    if any(
        p.topic == topic and (partition is None or p.partition == partition)
        for p in handler.partitions
    ):
        return True

    if any(t.name == topic for t in handler.topics):
        return True

    pattern = handler.pattern
    return bool(pattern and re.match(pattern.broker_address, topic))
