import asyncio
import time
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from typing import Any

from aiokafka import AIOKafkaConsumer

from faststream.kafka import KafkaBroker

from .prefill import BOOTSTRAP_SERVERS

MAX_POLL_RECORDS = 500
FETCH_MAX_BYTES = 50 * 1024 * 1024
WARMUP_FRACTION = 0.05


def new_group_id() -> str:
    return f"bench-{uuid.uuid4().hex}"


class SequenceTrackingMixin:
    EVENTS_PROCESSED: int

    def _init_sequence_tracking(self, expected_total: int) -> None:
        self._expected_total = expected_total
        self._expected_next = 0
        self._gaps = 0
        self.duplicated = 0

        self._warmup_seq = int(expected_total * WARMUP_FRACTION)
        self._last_seq = expected_total - 1
        self.window_start: tuple[float, float, int] | None = None
        self.window_end: tuple[float, float, int] | None = None
        self.done = asyncio.Event()

    def _track_message(self, key: bytes) -> None:
        seq = int(key)
        if seq < self._expected_next:
            self.duplicated += 1
        else:
            self._gaps += seq - self._expected_next
            self._expected_next = seq + 1

        if self.window_start is None and seq >= self._warmup_seq:
            self.window_start = self._mark()
        if seq >= self._last_seq and not self.done.is_set():
            self.window_end = self._mark()
            self.done.set()

    def _mark(self) -> tuple[float, float, int]:
        return time.perf_counter(), time.process_time(), self.EVENTS_PROCESSED

    @property
    def dropped(self) -> int:
        return self._gaps + max(self._expected_total - self._expected_next, 0)


class TestFaststreamKafkaCase(SequenceTrackingMixin):
    comment = "Consume Any Message"
    broker_type = "Kafka"
    max_poll_records = MAX_POLL_RECORDS
    fetch_max_bytes = FETCH_MAX_BYTES
    batch = False
    ack_mode = "ack_first"

    async def setup_method(self, prefill_messages: int, topic: str) -> None:
        self.EVENTS_PROCESSED = 0
        self._init_sequence_tracking(prefill_messages)
        self.group_id = new_group_id()

        broker = self.broker = KafkaBroker(
            BOOTSTRAP_SERVERS, logger=None, graceful_timeout=10
        )

        context = broker.context

        @broker.subscriber(
            topic,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            max_poll_records=MAX_POLL_RECORDS,
            fetch_max_bytes=FETCH_MAX_BYTES,
        )
        async def handle(message: Any) -> None:  # ruff: ignore[unused-function-argument]
            self.EVENTS_PROCESSED += 1
            self._track_message(context.get_local("message").raw_message.key)

        self.handler = handle

    @asynccontextmanager
    async def start(self) -> AsyncGenerator[None, None]:
        async with self.broker:
            await self.broker.start()
            yield


class TestPureKafkaCase(SequenceTrackingMixin):
    comment = "Pure aio-kafka client"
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
