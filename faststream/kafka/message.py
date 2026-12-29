from typing import Any, Protocol, TypeAlias

from aiokafka import (
    AIOKafkaConsumer,
    ConsumerRecord,
    TopicPartition as AIOKafkaTopicPartition,
)
from typing_extensions import TypeVar

from faststream.message import AckStatus, StreamMessage


class ConsumerProtocol(Protocol):
    """A protocol for Kafka consumers."""

    async def commit(self) -> None: ...

    def seek(
        self,
        partition: AIOKafkaTopicPartition,
        offset: int,
    ) -> None:
        pass


class FakeConsumer:
    """A fake Kafka consumer."""

    async def commit(self) -> None:
        pass

    def seek(
        self,
        partition: AIOKafkaTopicPartition,
        offset: int,
    ) -> None:
        pass


FAKE_CONSUMER = FakeConsumer()


class KafkaRawMessage(ConsumerRecord[Any, Any]):  # type: ignore[misc]
    consumer: AIOKafkaConsumer


_KafkaRaw: TypeAlias = ConsumerRecord[Any, Any] | tuple[ConsumerRecord[Any, Any], ...]
KafkaRawT = TypeVar("KafkaRawT", bound=_KafkaRaw, default=_KafkaRaw)


class KafkaMessage(StreamMessage[KafkaRawT]):
    """Represents a Kafka message in the FastStream framework.

    This class extends `StreamMessage` and is specialized for handling Kafka ConsumerRecord objects.
    """

    def __init__(
        self,
        raw_message: KafkaRawT,
        *args: Any,
        consumer: ConsumerProtocol,
        **kwargs: Any,
    ) -> None:
        super().__init__(raw_message, *args, **kwargs)
        self.consumer = consumer
        self.committed = AckStatus.ACKED

    @property
    def tombstone(self) -> bool:
        """Whether this single record has a null Kafka value."""
        return not self.has_body

    @property
    def batch_tombstones(self) -> tuple[bool, ...]:
        """Whether each record has a null Kafka value, in raw message order."""
        return self.batch_body_missing

    @property
    def raw_headers(self) -> dict[str, bytes | None]:
        """Original header bytes, or the first message's headers for a batch."""
        raw_message = self.raw_message
        if isinstance(raw_message, tuple):
            if not raw_message:
                return {}
            raw_message = raw_message[0]
        return dict(raw_message.headers)

    @property
    def batch_raw_headers(self) -> list[dict[str, bytes | None]]:
        """Original header bytes for every batch message; empty for a single message."""
        if isinstance(self.raw_message, tuple):
            return [dict(message.headers) for message in self.raw_message]
        return []


class KafkaAckableMessage(KafkaMessage[KafkaRawT]):
    def __init__(self, raw_message: KafkaRawT, *args: Any, **kwargs: Any) -> None:
        super().__init__(raw_message, *args, **kwargs)
        self.committed = None

    async def ack(self) -> None:
        if not self.committed:
            await self.consumer.commit()
        await super().ack()

    async def reject(self) -> None:
        await self.ack()

    async def nack(self) -> None:
        if not self.committed:
            # A batch may span several partitions: rewind each one to its earliest
            # record, so none of them is committed past an unprocessed message.
            records = (
                self.raw_message
                if isinstance(self.raw_message, tuple)
                else (self.raw_message,)
            )
            earliest: dict[AIOKafkaTopicPartition, int] = {}
            for record in records:
                topic_partition = AIOKafkaTopicPartition(record.topic, record.partition)
                offset = earliest.get(topic_partition)
                if offset is None or record.offset < offset:
                    earliest[topic_partition] = record.offset
            for topic_partition, offset in earliest.items():
                self.consumer.seek(partition=topic_partition, offset=offset)
        await super().nack()
