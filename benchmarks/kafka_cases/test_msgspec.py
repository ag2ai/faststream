import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress

import msgspec
from aiokafka import AIOKafkaConsumer
from fast_depends.msgspec import MsgSpecSerializer
from schemas.msgspec import Schema

from faststream.kafka import KafkaBroker

from .prefill import BOOTSTRAP_SERVERS
from .test_basic import (
    FETCH_MAX_BYTES,
    MAX_POLL_RECORDS,
    SequenceTrackingMixin,
    new_group_id,
)


class TestFaststreamKafkaMsgspecCase(SequenceTrackingMixin):
    comment = "Consume Msgspec Struct"
    broker_type = "Kafka"
    max_poll_records = MAX_POLL_RECORDS
    fetch_max_bytes = FETCH_MAX_BYTES
    batch = False
    ack_mode = "ack_first"

    async def setup_method(self, prefill_messages: int, topic: str) -> None:
        self.EVENTS_PROCESSED = 0
        self._init_sequence_tracking(prefill_messages)
        self.group_id = new_group_id()
        self.topic = topic

        broker = self.broker = KafkaBroker(
            BOOTSTRAP_SERVERS,
            logger=None,
            graceful_timeout=10,
            serializer=MsgSpecSerializer(use_fastdepends_errors=False),
        )

        context = broker.context

        @broker.subscriber(
            topic,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            max_poll_records=MAX_POLL_RECORDS,
            fetch_max_bytes=FETCH_MAX_BYTES,
        )
        async def handle(message: Schema) -> None:  # ruff: ignore[unused-function-argument]
            self.EVENTS_PROCESSED += 1
            self._track_message(context.get_local("message").raw_message.key)

        self.handler = handle

    @asynccontextmanager
    async def start(self) -> AsyncGenerator[None, None]:
        async with self.broker:
            await self.broker.start()
            yield


class TestPureKafkaMsgspecCase(SequenceTrackingMixin):
    comment = "Pure aio-kafka client with msgspec"
    broker_type = "Kafka"
    max_poll_records = MAX_POLL_RECORDS
    fetch_max_bytes = FETCH_MAX_BYTES
    batch = False
    ack_mode = "auto_commit"

    async def setup_method(self, prefill_messages: int, topic: str) -> None:
        self.EVENTS_PROCESSED = 0
        self._init_sequence_tracking(prefill_messages)
        self.group_id = new_group_id()
        self.topic = topic

    @asynccontextmanager
    async def start(self) -> AsyncGenerator[None, None]:
        consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            max_poll_records=MAX_POLL_RECORDS,
            fetch_max_bytes=FETCH_MAX_BYTES,
        )
        await consumer.start()

        stop_event = asyncio.Event()

        async def message_loop() -> None:
            try:
                async for msg in consumer:
                    if stop_event.is_set():
                        break
                    self.EVENTS_PROCESSED += 1
                    self._track_message(msg.key)
                    msgspec.json.decode(msg.value, type=Schema)
            except asyncio.CancelledError:
                pass

        task = asyncio.create_task(message_loop())
        try:
            yield
        finally:
            stop_event.set()
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            await consumer.stop()
