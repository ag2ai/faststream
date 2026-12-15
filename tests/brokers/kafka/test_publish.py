import asyncio
from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.errors import MessageSizeTooLargeError
from aiokafka.structs import RecordMetadata

from faststream import Context
from faststream._internal.kafka import encode_headers
from faststream.kafka import TOMBSTONE, KafkaPublishMessage, KafkaResponse, Topic
from faststream.kafka.exceptions import BatchBufferOverflowException
from tests.brokers.base.publish import (
    BrokerPublishTestcase,
    KafkaPublisherKeyTestcase,
    KafkaTombstonePublishTestcase,
    KafkaTombstoneRoutingTestcase,
    publisher_key_cases,
)
from tests.tools import spy_decorator

from .basic import KafkaMemoryTestcaseConfig, KafkaTestcaseConfig


@pytest.mark.kafka()
@pytest.mark.connected()
@pytest.mark.flaky(reruns=3, reruns_delay=1)
class TestPublish(
    KafkaTestcaseConfig, BrokerPublishTestcase, KafkaTombstoneRoutingTestcase
):
    topic_cls = Topic
    tombstone = TOMBSTONE
    returns_batch_metadata = True
    publish_message_cls = KafkaPublishMessage

    @pytest.mark.asyncio()
    async def test_tombstone_batch_uses_single_record_key_serializer(
        self, queue: str
    ) -> None:
        broker = self.get_broker(
            apply_types=True, key_serializer=lambda key: b"wire:" + key
        )
        records: asyncio.Queue[tuple[bytes, bytes | None]] = asyncio.Queue()
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any = Context("message")) -> None:
            records.put_nowait((msg.raw_message.key, msg.raw_message.value))

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish(b"live", queue, key=b"target", partition=0)
            await br.publish_batch(
                KafkaPublishMessage(b"keep", key=b"other"),
                KafkaPublishMessage(TOMBSTONE, key=b"target"),
                topic=queue,
                partition=0,
            )
            actual = [
                await asyncio.wait_for(records.get(), timeout=self.timeout)
                for _ in range(3)
            ]

        assert actual == [
            (b"wire:target", b"live"),
            (b"wire:other", b"keep"),
            (b"wire:target", None),
        ]

    @pytest.mark.asyncio()
    async def test_publish_batch(self, queue: str) -> None:
        pub_broker = self.get_broker()

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=2)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            record_metadata = await br.publish_batch(1, "hi", topic=queue)
            result, _ = await asyncio.wait(
                (
                    asyncio.create_task(msgs_queue.get()),
                    asyncio.create_task(msgs_queue.get()),
                ),
                timeout=3,
            )
            assert isinstance(record_metadata, RecordMetadata)

        assert {1, "hi"} == {r.result() for r in result}

    @pytest.mark.asyncio()
    async def test_batch_publisher_manual(self, queue: str) -> None:
        pub_broker = self.get_broker()

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=2)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        publisher = pub_broker.publisher(queue, batch=True)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(1, "hi")

            result, _ = await asyncio.wait(
                (
                    asyncio.create_task(msgs_queue.get()),
                    asyncio.create_task(msgs_queue.get()),
                ),
                timeout=3,
            )

        assert {1, "hi"} == {r.result() for r in result}

    @pytest.mark.asyncio()
    async def test_batch_publisher_decorator(self, queue: str) -> None:
        pub_broker = self.get_broker()

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=2)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        @pub_broker.publisher(queue, batch=True)
        @pub_broker.subscriber(*args2, **kwargs2)  # type: ignore[untyped-decorator]
        async def pub(m: Any) -> Any:
            return 1, "hi"

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            record_metadata = await br.publish("", queue + "1")

            result, _ = await asyncio.wait(
                (
                    asyncio.create_task(msgs_queue.get()),
                    asyncio.create_task(msgs_queue.get()),
                ),
                timeout=3,
            )
            assert isinstance(record_metadata, RecordMetadata)

        assert {1, "hi"} == {r.result() for r in result}

    @pytest.mark.asyncio()
    async def test_response(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        @pub_broker.publisher(queue + "1")
        async def handle() -> Any:
            return KafkaResponse(1, key=b"1")

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        @pub_broker.subscriber(*args2, **kwargs2)  # type: ignore[untyped-decorator]
        async def handle_next(msg: Any = Context("message")) -> None:
            mock(
                body=msg.body,
                key=msg.raw_message.key,
            )
            event.set()

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_once_with(
            body=b"1",
            key=b"1",
        )

    @pytest.mark.asyncio()
    async def test_return_future(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            pass

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            batch_record_metadata_future = await br.publish_batch(
                1,
                "hi",
                topic=queue,
                no_confirm=True,
            )
            record_metadata_future = await br.publish("", topic=queue, no_confirm=True)
            assert isinstance(batch_record_metadata_future, asyncio.Future)
            assert isinstance(record_metadata_future, asyncio.Future)

    @pytest.mark.asyncio()
    async def test_raise_buffer_overflow_exception(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker(max_batch_size=16)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            pass

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            with (
                patch(
                    "faststream.kafka.publisher.producer.encode_headers",
                    wraps=encode_headers,
                ) as headers,
                pytest.raises(BatchBufferOverflowException) as e,
            ):
                _ = await br.publish_batch(
                    1, "Hello, world!", "after overflow", topic=queue, no_confirm=True
                )
            assert e.value.message_position == 1
            assert headers.call_count == 2

    @pytest.mark.asyncio()
    async def test_can_explicitly_publish_on_partition_0_from_publisher(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker()

        with patch(
            "aiokafka.AIOKafkaProducer.send",
            autospec=True,
        ) as producer_send_mock:
            async with self.patch_broker(pub_broker) as br:
                publisher = br.publisher(queue)
                await br.start()
                _ = await publisher.publish("Hello, world!", partition=0, no_confirm=True)

        producer_send_mock.assert_called_once()
        assert producer_send_mock.mock_calls[0].kwargs["partition"] == 0

    @pytest.mark.asyncio()
    @publisher_key_cases
    @pytest.mark.parametrize(
        "batch", (pytest.param(False, id="single"), pytest.param(True, id="batch"))
    )
    async def test_publish_key_override(
        self, queue: str, key: bytes | None, expected: bytes, batch: bool
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3355."""
        broker = self.get_broker()
        publisher = broker.publisher(queue, key=b"default", batch=batch)
        args, kwargs = self.get_subscriber_params(queue)
        subscriber = broker.subscriber(*args, **kwargs)

        async with broker:
            await broker.start()
            await publisher.publish("hello", key=key)
            message = await subscriber.get_one(timeout=self.timeout)

        assert message is not None
        assert message.raw_message.key == expected

    @pytest.mark.asyncio()
    async def test_batch_publisher_manual_with_key(self, queue: str) -> None:
        pub_broker = self.get_broker(apply_types=True)

        messages_queue: asyncio.Queue[tuple[Any, bytes | None]] = asyncio.Queue()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, raw_msg: Any = Context("message")) -> None:
            await messages_queue.put((msg, raw_msg.raw_message.key))

        publisher = pub_broker.publisher(queue, batch=True)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(1, "hi", key=b"my_key")

            received = []
            for _ in range(2):
                msg, key = await asyncio.wait_for(
                    messages_queue.get(), timeout=self.timeout
                )
                received.append((msg, key))

        assert len(received) == 2
        assert all(key == b"my_key" for _, key in received)

        bodies = {msg for msg, _ in received}
        assert bodies == {1, "hi"}

        assert messages_queue.empty()

    @pytest.mark.asyncio()
    async def test_batch_publisher_default_key_from_factory(self, queue: str) -> None:
        pub_broker = self.get_broker(apply_types=True)

        messages_queue: asyncio.Queue[tuple[Any, bytes | None]] = asyncio.Queue()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, raw_msg: Any = Context("message")) -> None:
            await messages_queue.put((msg, raw_msg.raw_message.key))

        publisher = pub_broker.publisher(queue, batch=True, key=b"default_key")

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(1, "hi")

            received = []
            for _ in range(2):
                msg, key = await asyncio.wait_for(
                    messages_queue.get(), timeout=self.timeout
                )
                received.append((msg, key))

        assert len(received) == 2
        assert all(key == b"default_key" for _, key in received)

        bodies = {msg for msg, _ in received}
        assert bodies == {1, "hi"}

        assert messages_queue.empty()

    @pytest.mark.asyncio()
    async def test_batch_publisher_with_kafka_response_per_message_keys(
        self, queue: str
    ) -> None:
        """Test using KafkaResponse to set different keys for each message."""
        pub_broker = self.get_broker(apply_types=True)

        messages_queue: asyncio.Queue[tuple[Any, bytes | None]] = asyncio.Queue()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, raw_msg: Any = Context("message")) -> None:
            await messages_queue.put((msg, raw_msg.raw_message.key))

        publisher = pub_broker.publisher(queue, batch=True)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(
                KafkaPublishMessage("message1", key=b"key1"),
                KafkaPublishMessage("message2", key=b"key2"),
                "message3",
            )

            received = []
            for _ in range(3):
                msg, key = await asyncio.wait_for(
                    messages_queue.get(), timeout=self.timeout
                )
                received.append((msg, key))

        received_set = set(received)
        expected_set = {
            ("message1", b"key1"),
            ("message2", b"key2"),
            ("message3", None),
        }
        assert received_set == expected_set, (
            f"Expected {expected_set}, got {received_set}"
        )

        assert messages_queue.empty()

    @pytest.mark.asyncio()
    async def test_batch_publisher_kafka_response_with_default_key(
        self, queue: str
    ) -> None:
        """Test KafkaResponse with publisher default key fallback."""
        pub_broker = self.get_broker(apply_types=True)

        messages_queue: asyncio.Queue[tuple[Any, bytes | None]] = asyncio.Queue()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, raw_msg: Any = Context("message")) -> None:
            await messages_queue.put((msg, raw_msg.raw_message.key))

        publisher = pub_broker.publisher(queue, batch=True, key=b"default_key")

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(
                "message1",
                KafkaResponse("message2", key=b"explicit_key"),
                KafkaResponse("message3", key=b"another_key"),
            )

            received = []
            for _ in range(3):
                msg, key = await asyncio.wait_for(
                    messages_queue.get(), timeout=self.timeout
                )
                received.append((msg, key))

        received_set = set(received)
        expected_set = {
            ("message1", b"default_key"),
            ("message2", b"explicit_key"),
            ("message3", b"another_key"),
        }
        assert received_set == expected_set, (
            f"Expected {expected_set}, got {received_set}"
        )

        assert messages_queue.empty()

    @pytest.mark.asyncio()
    async def test_batch_publisher_with_kafka_response_without_keys(
        self, queue: str
    ) -> None:
        """Test using KafkaResponse to set different keys for each message."""
        pub_broker = self.get_broker(apply_types=True)

        messages_queue: asyncio.Queue[tuple[Any, bytes | None]] = asyncio.Queue()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, raw_msg: Any = Context("message")) -> None:
            await messages_queue.put((msg, raw_msg.raw_message.key))

        publisher = pub_broker.publisher(queue, batch=True)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await publisher.publish(
                "message1",
                "message2",
                "message3",
            )

            received = []
            for _ in range(3):
                msg, key = await asyncio.wait_for(
                    messages_queue.get(), timeout=self.timeout
                )
                received.append((msg, key))

        received_set = set(received)
        expected_set = {
            ("message1", None),
            ("message2", None),
            ("message3", None),
        }
        assert received_set == expected_set, (
            f"Expected {expected_set}, got {received_set}"
        )

        assert messages_queue.empty()


@pytest.mark.kafka()
class TestTombstonePublish(KafkaMemoryTestcaseConfig, KafkaTombstonePublishTestcase):
    tombstone = TOMBSTONE
    kafka_response = KafkaPublishMessage

    @staticmethod
    def get_raw_record(record: Any) -> tuple[bytes | None, bytes | None, int]:
        return record.key, record.value, record.partition


@pytest.mark.kafka()
class TestPublisherKey(KafkaMemoryTestcaseConfig, KafkaPublisherKeyTestcase):
    response_class = KafkaResponse


class _ObservedDelivery(asyncio.Future[RecordMetadata]):
    def __init__(self) -> None:
        super().__init__()
        self.observed = asyncio.Event()

    def exception(self) -> BaseException | None:
        self.observed.set()
        return super().exception()

    async def assert_late_failure_observed(self) -> None:
        assert not self.done()
        self.set_exception(RuntimeError("first delivery failed"))
        await asyncio.wait_for(self.observed.wait(), timeout=3)


@pytest.mark.kafka()
@pytest.mark.connected()
@pytest.mark.asyncio()
class TestKafkaTombstone(KafkaTestcaseConfig):
    async def test_oversized_record_rejects_batch_before_enqueue(
        self, queue: str
    ) -> None:
        async with self.get_broker(max_request_size=1024) as broker:
            with (
                patch.object(
                    AIOKafkaProducer, "send", spy_decorator(AIOKafkaProducer.send)
                ) as send,
                pytest.raises(MessageSizeTooLargeError, match="max_request_size"),
            ):
                await broker.publish_batch(
                    KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                    KafkaPublishMessage(bytes(2048), key=b"large"),
                    topic=queue,
                )

        send.mock.assert_not_called()

    async def test_null_serialized_key_rejects_batch_before_enqueue(
        self, queue: str
    ) -> None:
        def serialize(key: bytes) -> bytes | None:
            return None if key == b"delete" else key

        async with self.get_broker(key_serializer=serialize) as broker:
            with (
                patch.object(
                    AIOKafkaProducer, "send", spy_decorator(AIOKafkaProducer.send)
                ) as send,
                pytest.raises(
                    ValueError, match="requires a key that serializes to bytes"
                ),
            ):
                await broker.publish_batch(
                    KafkaPublishMessage(b"keep", key=b"keep"),
                    KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                    topic=queue,
                )

        send.mock.assert_not_called()

    async def test_enqueue_failure_raises_before_returning_confirmation(
        self, queue: str
    ) -> None:
        first = _ObservedDelivery()

        async with self.get_broker() as broker:
            with (
                patch.object(
                    AIOKafkaProducer,
                    "send",
                    side_effect=[first, RuntimeError("enqueue failed")],
                ),
                pytest.raises(RuntimeError, match="enqueue failed"),
            ):
                _ = await broker.publish_batch(
                    KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                    KafkaPublishMessage(b"keep", key=b"keep"),
                    topic=queue,
                    no_confirm=True,
                )

            await first.assert_late_failure_observed()

    async def test_cancelled_enqueue_observes_pending_delivery(self, queue: str) -> None:
        first = _ObservedDelivery()
        enqueuing_second = asyncio.Event()

        async def enqueue(
            _: str, *, key: bytes, **kwargs: object
        ) -> asyncio.Future[RecordMetadata]:
            if key == b"delete":
                return first
            enqueuing_second.set()
            return await asyncio.Future()

        async with self.get_broker() as broker:
            with patch.object(AIOKafkaProducer, "send", side_effect=enqueue):
                publishing = asyncio.create_task(
                    broker.publish_batch(
                        KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                        KafkaPublishMessage(b"keep", key=b"keep"),
                        topic=queue,
                    )
                )
                try:
                    await asyncio.wait_for(enqueuing_second.wait(), timeout=self.timeout)
                finally:
                    publishing.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await publishing

            await first.assert_late_failure_observed()

    async def test_publish_raises_second_delivery_error_before_first_ack(
        self, queue: str
    ) -> None:
        first = _ObservedDelivery()
        second: asyncio.Future[RecordMetadata] = asyncio.Future()

        async with self.get_broker() as broker:
            second.set_exception(RuntimeError("second delivery failed"))
            with (
                patch.object(AIOKafkaProducer, "send", side_effect=[first, second]),
                pytest.raises(RuntimeError, match="second delivery failed"),
            ):
                await asyncio.wait_for(
                    broker.publish_batch(
                        KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                        KafkaPublishMessage(b"keep", key=b"keep"),
                        topic=queue,
                    ),
                    timeout=self.timeout,
                )

            await first.assert_late_failure_observed()

    async def test_confirmation_reports_second_delivery_error_before_first_ack(
        self, queue: str
    ) -> None:
        first = _ObservedDelivery()
        second: asyncio.Future[RecordMetadata] = asyncio.Future()

        async with self.get_broker() as broker:
            with patch.object(AIOKafkaProducer, "send", side_effect=[first, second]):
                confirmation = await broker.publish_batch(
                    KafkaPublishMessage(TOMBSTONE, key=b"delete"),
                    KafkaPublishMessage(b"keep", key=b"keep"),
                    topic=queue,
                    no_confirm=True,
                )

            assert not confirmation.done()
            second.set_exception(RuntimeError("second delivery failed"))
            with pytest.raises(RuntimeError, match="second delivery failed"):
                await asyncio.wait_for(confirmation, timeout=self.timeout)

            await first.assert_late_failure_observed()

    async def test_partitioner_uses_each_serialized_key(self, queue: str) -> None:
        partition = 0

        def serialize(key: bytes) -> bytes:
            nonlocal partition
            shard, wire_key = key.split(b":")
            partition = int(shard)
            return wire_key

        def partitioner(_key: bytes, _all: list[int], _available: list[int]) -> int:
            return partition

        broker = self.get_broker(
            key_serializer=serialize,
            partitioner=partitioner,
        )
        subscriber = broker.subscriber(
            Topic(queue, num_partitions=2), group_id=queue, auto_offset_reset="earliest"
        )
        async with broker:
            await broker.start()
            first = await broker.publish(b"first", queue, key=b"0:A")
            second = await broker.publish(b"second", queue, key=b"1:B")
            await broker.publish_batch(
                KafkaPublishMessage(b"before-delete", key=b"0:A"),
                KafkaPublishMessage(TOMBSTONE, key=b"0:A"),
                KafkaPublishMessage(b"update", key=b"1:B"),
                topic=queue,
            )

            expected = {
                b"first": (b"A", first.partition),
                b"second": (b"B", second.partition),
                b"before-delete": (b"A", first.partition),
                None: (b"A", first.partition),
                b"update": (b"B", second.partition),
            }
            received = {}
            for _ in range(len(expected)):
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                raw = message.raw_message
                assert not isinstance(raw, tuple)
                received[raw.value] = (raw.key, raw.partition)

        assert received == expected

    async def test_reused_buffers_preserve_each_serialized_key_and_value(
        self, queue: str
    ) -> None:
        def buffered_serializer() -> Callable[[bytes], bytearray]:
            buffer = bytearray()

            def serialize(value: bytes) -> bytearray:
                buffer[:] = value
                return buffer

            return serialize

        broker = self.get_broker(
            key_serializer=buffered_serializer(),
            value_serializer=buffered_serializer(),
        )
        subscriber = broker.subscriber(
            Topic(queue, num_partitions=2), group_id=queue, auto_offset_reset="earliest"
        )
        async with broker:
            await broker.start()
            first = await broker.publish(b"first", queue, key=b"A")
            second = await broker.publish(b"second", queue, key=b"B")
            await broker.publish_batch(
                KafkaPublishMessage(b"before-delete", key=b"A"),
                KafkaPublishMessage(TOMBSTONE, key=b"A"),
                KafkaPublishMessage(b"update", key=b"B"),
                topic=queue,
            )

            expected = {
                b"first": (b"A", first.partition),
                b"second": (b"B", second.partition),
                b"before-delete": (b"A", first.partition),
                None: (b"A", first.partition),
                b"update": (b"B", second.partition),
            }
            received = {}
            for _ in range(len(expected)):
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                raw = message.raw_message
                assert not isinstance(raw, tuple)
                received[raw.value] = (raw.key, raw.partition)

        assert received == expected
