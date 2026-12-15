import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from aiokafka import ConsumerRecord
from dirty_equals import IsStr, IsUUID
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import Span, TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes as SpanAttr
from opentelemetry.trace import SpanKind

from faststream import ContextRepo, PublishType
from faststream.kafka import KafkaPublishCommand, TestKafkaBroker, Topic
from faststream.kafka.opentelemetry import KafkaTelemetryMiddleware
from faststream.opentelemetry import Baggage, CurrentBaggage
from faststream.opentelemetry.consts import (
    MESSAGING_DESTINATION_PUBLISH_NAME,
    MessageAction as Action,
)
from tests.brokers.kafka.basic import KafkaTestcaseConfig
from tests.opentelemetry.basic import (
    LocalTelemetryTestcase,
    counter_point,
    histogram_point,
)
from tests.opentelemetry.kafka_destination import BatchDestinationCase


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_publish_scope_command_keywords(context: ContextRepo) -> None:
    scope = KafkaTelemetryMiddleware()(None, context=context)
    command = KafkaPublishCommand(
        "hello", topic="events", _publish_type=PublishType.PUBLISH
    )
    call_next = AsyncMock()

    await scope.publish_scope(call_next, cmd=command)
    await scope.publish_scope(call_next, msg=command)

    assert call_next.await_args_list == [call(command), call(command)]


@pytest.mark.kafka()
@pytest.mark.connected()
class TestTelemetry(KafkaTestcaseConfig, LocalTelemetryTestcase):
    messaging_system = "kafka"
    include_messages_counters = True
    telemetry_middleware_class = KafkaTelemetryMiddleware

    def assert_span(
        self,
        span: Span,
        action: str,
        queue: str,
        msg: str,
        parent_span_id: int | None = None,
    ) -> None:
        attrs = span.attributes
        assert attrs[SpanAttr.MESSAGING_SYSTEM] == self.messaging_system
        assert attrs[SpanAttr.MESSAGING_MESSAGE_CONVERSATION_ID] == IsUUID
        assert span.name == f"{self.destination_name(queue)} {action}"
        assert span.kind in {SpanKind.CONSUMER, SpanKind.PRODUCER}

        if span.kind == SpanKind.PRODUCER and action in {Action.CREATE, Action.PUBLISH}:
            assert attrs[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

        if span.kind == SpanKind.CONSUMER and action in {Action.CREATE, Action.PROCESS}:
            assert attrs[SpanAttr.MESSAGING_DESTINATION_NAME] == queue
            assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
            assert attrs[SpanAttr.MESSAGING_MESSAGE_ID] == IsStr(regex=r"0-.+")
            assert attrs[SpanAttr.MESSAGING_KAFKA_DESTINATION_PARTITION] == 0
            assert attrs[SpanAttr.MESSAGING_KAFKA_MESSAGE_OFFSET] == 0

        if action == Action.PROCESS:
            assert attrs[SpanAttr.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES] == len(msg)
            assert attrs[SpanAttr.MESSAGING_OPERATION] == action

        if action == Action.PUBLISH:
            assert attrs[SpanAttr.MESSAGING_OPERATION] == action

        if parent_span_id:
            assert span.parent
            assert span.parent.span_id == parent_span_id

    async def test_batch(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(
            meter_provider=meter_provider,
            tracer_provider=tracer_provider,
        )
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        expected_msg_count = 3
        expected_link_count = 1
        expected_link_attrs = {"messaging.batch.message_count": 3}
        expected_baggage = {"with_batch": "True", "foo": "bar"}
        expected_baggage_batch = [
            {"with_batch": "True", "foo": "bar"},
        ] * expected_msg_count

        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any, baggage: CurrentBaggage) -> None:
            mock(m, baggage=baggage.get_all(), batch=baggage.get_all_batch())
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            tasks = (
                asyncio.create_task(
                    br.publish_batch(
                        1,
                        "hi",
                        3,
                        topic=queue,
                        headers=Baggage({"foo": "bar"}).to_headers(),
                    ),
                ),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        metrics = self.get_metrics(metric_reader)
        spans = self.get_spans(trace_exporter)
        _, publish, create_process, process = spans

        assert process.attributes[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

        assert (
            publish.attributes[SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT]
            == expected_msg_count
        )
        assert (
            process.attributes[SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT]
            == expected_msg_count
        )
        assert len(create_process.links) == expected_link_count
        assert create_process.links[0].attributes == expected_link_attrs
        self.assert_metrics(metrics, count=expected_msg_count)

        assert event.is_set()
        mock.assert_called_once_with(
            [1, "hi", 3],
            baggage=expected_baggage,
            batch=expected_baggage_batch,
        )

    async def test_batch_publish_with_single_consume(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        mid = self.telemetry_middleware_class(
            meter_provider=meter_provider,
            tracer_provider=tracer_provider,
        )
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=3)
        expected_msg_count = 3
        expected_link_count = 1
        expected_span_count = 8
        expected_pub_batch_count = 1
        expected_baggage = {"with_batch": "True", "foo": "bar"}

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any, baggage: CurrentBaggage) -> None:
            mock(baggage=baggage.get_all(), batch=baggage.get_all_batch())
            await msgs_queue.put(msg)

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish_batch(
                1,
                "hi",
                3,
                topic=queue,
                headers=Baggage({"foo": "bar"}).to_headers(),
            )
            result, _ = await asyncio.wait(
                (
                    asyncio.create_task(msgs_queue.get()),
                    asyncio.create_task(msgs_queue.get()),
                    asyncio.create_task(msgs_queue.get()),
                ),
                timeout=self.timeout,
            )

        metrics = self.get_metrics(metric_reader)
        proc_dur, proc_msg, pub_dur, pub_msg = metrics
        spans = self.get_spans(trace_exporter)
        publish = spans[1]
        create_processes = [spans[2], spans[4], spans[6]]

        assert len(spans) == expected_span_count
        assert (
            publish.attributes[SpanAttr.MESSAGING_BATCH_MESSAGE_COUNT]
            == expected_msg_count
        )
        for cp in create_processes:
            assert len(cp.links) == expected_link_count

        assert counter_point(proc_msg).value == expected_msg_count
        assert counter_point(pub_msg).value == expected_msg_count
        assert histogram_point(proc_dur).count == expected_msg_count
        assert histogram_point(pub_dur).count == expected_pub_batch_count

        assert {1, "hi", 3} == {r.result() for r in result}
        expected_call = call(baggage=expected_baggage, batch=[])
        assert mock.call_args_list == [expected_call] * expected_msg_count

    async def test_single_publish_with_batch_consume(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(
            meter_provider=meter_provider,
            tracer_provider=tracer_provider,
        )
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        expected_msg_count = 2
        expected_link_count = 2
        expected_span_count = 6
        expected_process_batch_count = 1
        expected_baggage = {"foo": "bar", "bar": "baz"}

        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any, baggage: CurrentBaggage) -> None:
            m.sort()
            mock(m, baggage=baggage.get_all(), batch_size=len(baggage.get_all_batch()))
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            tasks = (
                asyncio.create_task(
                    br.publish(
                        "hi",
                        topic=queue,
                        headers=Baggage({"foo": "bar"}).to_headers(),
                    ),
                ),
                asyncio.create_task(
                    br.publish(
                        "buy",
                        topic=queue,
                        headers=Baggage({"bar": "baz"}).to_headers(),
                    ),
                ),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        metrics = self.get_metrics(metric_reader)
        proc_dur, proc_msg, pub_dur, pub_msg = metrics
        spans = self.get_spans(trace_exporter)
        create_process, process = spans[-2:]

        assert process.attributes[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

        assert len(spans) == expected_span_count
        assert len(create_process.links) == expected_link_count
        assert counter_point(proc_msg).value == expected_msg_count
        assert counter_point(pub_msg).value == expected_msg_count
        assert histogram_point(proc_dur).count == expected_process_batch_count
        assert histogram_point(pub_dur).count == expected_msg_count

        assert event.is_set()
        mock.assert_called_once_with(
            ["buy", "hi"],
            baggage=expected_baggage,
            batch_size=expected_msg_count,
        )


@pytest.mark.kafka()
class TestBatchDestination(KafkaTestcaseConfig, BatchDestinationCase):
    telemetry_middleware_class = KafkaTelemetryMiddleware
    topic_class = Topic
    test_broker_class = TestKafkaBroker

    @staticmethod
    def record_value(record: ConsumerRecord) -> bytes:
        value = record.value
        assert isinstance(value, bytes)
        return value
