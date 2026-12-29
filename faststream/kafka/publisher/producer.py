import asyncio
from abc import abstractmethod
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Optional, Union

from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.kafka import encode_headers
from faststream._internal.kafka.tombstone import (
    encode_kafka_batch,
    encode_or_tombstone,
    tombstone_to_none,
)
from faststream._internal.parser import DefaultCodec
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException
from faststream.kafka._compat import AIOKAFKA_V011, get_batch_key_serializer
from faststream.kafka.exceptions import BatchBufferOverflowException
from faststream.kafka.message import KafkaMessage
from faststream.kafka.parser import AioKafkaParser
from faststream.kafka.response import KafkaPublishCommand

from .driver import AioKafkaDriver
from .state import EmptyProducerState, ProducerState, RealProducer

if TYPE_CHECKING:
    from typing import TypeAlias

    from aiokafka import AIOKafkaProducer, ConsumerRecord
    from aiokafka.structs import RecordMetadata
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import DecodedMessage
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import CustomCallable

    _Record: TypeAlias = ConsumerRecord[Any, Any]


class AioKafkaFastProducer(ProducerProto[KafkaPublishCommand]):
    __slots__ = ()

    @staticmethod
    def _get_request_parser_and_decoder(
        parser: Optional["CustomCallable"],
        decoder: Optional["CustomCallable"],
    ) -> tuple[
        "ParserComposition[_Record, KafkaMessage[_Record]]",
        "ParserComposition[KafkaMessage[_Record], DecodedMessage]",
    ]:
        default = AioKafkaParser(msg_class=KafkaMessage, regex=None)
        return (
            ParserComposition(parser, default.parse_message),
            ParserComposition(decoder, default.decode_message),
        )

    async def connect(
        self,
        producer: "AIOKafkaProducer",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
        *,
        key_serializer: Callable[[Any], bytes] | None = None,
    ) -> None: ...

    async def disconnect(self) -> None: ...

    def __bool__(self) -> bool:
        return False

    @property
    def closed(self) -> bool:
        return True

    async def flush(self) -> None:  # ruff: ignore[unused-self]
        return None

    @abstractmethod
    async def publish(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]: ...

    @abstractmethod
    async def publish_batch(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]: ...

    @override
    async def request(self, cmd: "KafkaPublishCommand") -> Any:
        msg = "Kafka doesn't support `request` method without test client."
        raise FeatureNotSupportedException(msg)


class AioKafkaFastProducerImpl(AioKafkaFastProducer):
    """A class to represent Kafka producer."""

    __slots__ = (
        "_batch_key_serializer",
        "_decoder",
        "_parser",
        "_producer",
        "codec",
        "serializer",
    )

    def __init__(
        self,
        parser: Optional["CustomCallable"],
        decoder: Optional["CustomCallable"],
    ) -> None:
        self._batch_key_serializer = get_batch_key_serializer(None)
        self._producer: ProducerState = EmptyProducerState()
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()

        self._parser, self._decoder = self._get_request_parser_and_decoder(
            parser, decoder
        )

    async def connect(
        self,
        producer: "AIOKafkaProducer",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
        *,
        key_serializer: Callable[[Any], bytes] | None = None,
    ) -> None:
        self._batch_key_serializer = get_batch_key_serializer(key_serializer)
        self.serializer = serializer
        self.codec = codec or DefaultCodec()
        await producer.start()
        self._producer = RealProducer(producer)

    async def disconnect(self) -> None:
        producer = self._producer
        self._producer = EmptyProducerState()
        await producer.stop()

    def __bool__(self) -> bool:
        return bool(self._producer)

    @property
    def closed(self) -> bool:
        return self._producer.closed

    async def flush(self) -> None:
        await self._producer.flush()

    @override
    async def publish(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]:
        """Publish a message to a topic."""
        message, content_type = await encode_or_tombstone(
            cmd.body,
            self.codec,
            self.serializer,
            key=cmd.key,
            none_is_tombstone=cmd.key is not None,
        )

        headers_to_send = {
            "content-type": content_type or "",
            **cmd.headers_to_publish(),
        }

        send_future = await self._producer.producer.send(
            topic=cmd.destination,
            value=message,
            key=cmd.key,
            partition=cmd.partition,
            timestamp_ms=cmd.timestamp_ms,
            headers=encode_headers(headers_to_send),
        )

        if not cmd.no_confirm:
            return await send_future
        return send_future

    @override
    async def publish_batch(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]:
        """Publish a batch of messages to a topic."""
        headers_to_send = cmd.headers_to_publish()

        encoded_batch, explicit = await encode_kafka_batch(
            cmd.batch_bodies, self.codec, self.serializer, cmd.key_for
        )
        producer = self._producer.producer
        records = (
            (
                cmd.key_for(index),
                value,
                encode_headers(
                    {"content-type": content_type, **headers_to_send}
                    if content_type
                    else headers_to_send
                ),
            )
            for index, (value, content_type) in enumerate(encoded_batch)
        )
        if explicit and cmd.partition is None:
            assert isinstance(producer, AioKafkaDriver)
            await producer.partitions_for(cmd.destination)
            prepared = [
                producer.prepare_record(
                    cmd.destination, key=key, value=value, headers=headers
                )
                for key, value, headers in records
            ]
            pending: list[asyncio.Future[RecordMetadata]] = []
            try:
                for record in prepared:
                    confirmation = await producer.send(
                        cmd.destination,
                        key=record.key,
                        value=record.value,
                        partition=record.partition,
                        timestamp_ms=cmd.timestamp_ms,
                        headers=record.headers,
                    )
                    pending.append(confirmation)
            except BaseException:
                for confirmation in pending:
                    confirmation.add_done_callback(_consume_delivery_error)
                raise
            confirmations = asyncio.gather(*pending)
            confirmations.add_done_callback(_consume_delivery_error)
            send_future = asyncio.create_task(_confirm_batch(confirmations))
        else:
            batch = producer.create_batch()
            for index, (key, value, headers) in enumerate(records):
                metadata = batch.append(
                    key=self._batch_key_serializer(key),
                    value=value if AIOKAFKA_V011 else tombstone_to_none(value),
                    timestamp=cmd.timestamp_ms,
                    headers=headers,
                )
                if metadata is None:
                    raise BatchBufferOverflowException(message_position=index)
            send_future = await producer.send_batch(
                batch, cmd.destination, partition=cmd.partition
            )
        if not cmd.no_confirm:
            return await send_future
        return send_future


class FakeAioKafkaFastProducer(AioKafkaFastProducer):
    __slots__ = ()

    async def connect(
        self,
        producer: "AIOKafkaProducer",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
        *,
        key_serializer: Callable[[Any], bytes] | None = None,
    ) -> None:
        raise NotImplementedError

    async def disconnect(self) -> None:
        raise NotImplementedError

    def __bool__(self) -> bool:
        return False

    @property
    def closed(self) -> bool:
        raise NotImplementedError

    async def flush(self) -> None:
        raise NotImplementedError

    async def publish(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]:
        raise NotImplementedError

    async def publish_batch(
        self,
        cmd: "KafkaPublishCommand",
    ) -> Union["asyncio.Future[RecordMetadata]", "RecordMetadata"]:
        raise NotImplementedError


async def _confirm_batch(
    confirmations: asyncio.Future[list["RecordMetadata"]],
) -> "RecordMetadata":
    results = await asyncio.shield(confirmations)
    return results[0]


def _consume_delivery_error(confirmation: asyncio.Future[Any]) -> None:
    if not confirmation.cancelled():
        confirmation.exception()
