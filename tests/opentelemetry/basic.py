import asyncio
from collections.abc import Callable
from types import TracebackType
from typing import Any, cast
from unittest.mock import MagicMock, call

import pytest
from dirty_equals import IsFloat, IsUUID
from opentelemetry import baggage, context
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    HistogramDataPoint,
    InMemoryMetricReader,
    Metric,
    NumberDataPoint,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import Span, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes as SpanAttr
from opentelemetry.trace import SpanKind, get_current_span

from faststream import BaseMiddleware
from faststream.opentelemetry import Baggage, CurrentBaggage, CurrentSpan
from faststream.opentelemetry.consts import (
    ERROR_TYPE,
    MESSAGING_DESTINATION_PUBLISH_NAME,
    MessageAction as Action,
)
from faststream.opentelemetry.middleware import TelemetryMiddleware
from tests.brokers.base.basic import BaseTestcaseConfig


class TelemetrySpanTestcase:
    @staticmethod
    def get_spans(exporter: InMemorySpanExporter) -> list[Span]:
        spans = cast("tuple[Span, ...]", exporter.get_finished_spans())
        return sorted(spans, key=lambda s: s.start_time or 0)

    @pytest.fixture()
    def trace_exporter(self, tracer_provider: TracerProvider) -> InMemorySpanExporter:
        exporter = InMemorySpanExporter()
        tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
        return exporter


@pytest.mark.asyncio()
class LocalTelemetryTestcase(TelemetrySpanTestcase, BaseTestcaseConfig[Any]):
    messaging_system: str
    include_messages_counters: bool
    resource: Resource = Resource.create(attributes={"service.name": "faststream.test"})
    telemetry_middleware_class: Callable[..., TelemetryMiddleware[Any]]

    # These tests use the patched broker as the broker itself; the base signature
    # types it as a context manager around one.
    def patch_broker(self, *brokers: Any, **kwargs: Any) -> Any:
        return super().patch_broker(*brokers, **kwargs)

    def destination_name(self, queue: str) -> str:
        return queue

    @staticmethod
    def get_metrics(
        reader: InMemoryMetricReader,
    ) -> list[Metric]:
        """Get sorted metrics.

        Return order:
            - messaging.process.duration
            - messaging.process.messages
            - messaging.publish.duration
            - messaging.publish.messages
        """
        data = reader.get_metrics_data()
        assert data
        metrics = data.resource_metrics[0].scope_metrics[0].metrics
        return sorted(metrics, key=lambda m: m.name)

    @pytest.fixture()
    def tracer_provider(self) -> TracerProvider:
        return TracerProvider(resource=self.resource)

    @pytest.fixture()
    def metric_reader(self) -> InMemoryMetricReader:
        return InMemoryMetricReader()

    @pytest.fixture()
    def meter_provider(self, metric_reader: InMemoryMetricReader) -> MeterProvider:
        return MeterProvider(metric_readers=(metric_reader,), resource=self.resource)

    def assert_span(
        self,
        span: Span,
        action: str,
        queue: str,
        msg: str,
        parent_span_id: int | None = None,
    ) -> None:
        attrs = span.attributes
        assert attrs[SpanAttr.MESSAGING_SYSTEM] == self.messaging_system, attrs[
            SpanAttr.MESSAGING_SYSTEM
        ]
        assert attrs[SpanAttr.MESSAGING_MESSAGE_CONVERSATION_ID] == IsUUID, attrs[
            SpanAttr.MESSAGING_MESSAGE_CONVERSATION_ID
        ]
        assert span.name == f"{self.destination_name(queue)} {action}", span.name
        assert span.kind in {SpanKind.CONSUMER, SpanKind.PRODUCER}, span.kind

        if span.kind == SpanKind.PRODUCER and action in {Action.CREATE, Action.PUBLISH}:
            assert attrs[SpanAttr.MESSAGING_DESTINATION_NAME] == queue, attrs[
                SpanAttr.MESSAGING_DESTINATION_NAME
            ]

        if span.kind == SpanKind.CONSUMER and action in {Action.CREATE, Action.PROCESS}:
            assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue, attrs[
                MESSAGING_DESTINATION_PUBLISH_NAME
            ]
            assert attrs[SpanAttr.MESSAGING_MESSAGE_ID] == IsUUID, attrs[
                SpanAttr.MESSAGING_MESSAGE_ID
            ]

        if action == Action.PROCESS:
            assert attrs[SpanAttr.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES] == len(msg), (
                attrs[SpanAttr.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES]
            )
            assert attrs[SpanAttr.MESSAGING_OPERATION] == action, attrs[
                SpanAttr.MESSAGING_OPERATION
            ]

        if action == Action.PUBLISH:
            assert attrs[SpanAttr.MESSAGING_OPERATION] == action, attrs[
                SpanAttr.MESSAGING_OPERATION
            ]

        if parent_span_id:
            assert span.parent
            assert span.parent.span_id == parent_span_id, span.parent.span_id

    def assert_metrics(
        self,
        metrics: list[Metric],
        count: int = 1,
        error_type: str | None = None,
    ) -> None:
        if self.include_messages_counters:
            assert len(metrics) == 4
            proc_dur, proc_msg, pub_dur, pub_msg = metrics

            assert counter_point(proc_msg).value == count
            assert counter_point(pub_msg).value == count

        else:
            assert len(metrics) == 2
            proc_dur, pub_dur = metrics

        if error_type:
            assert (histogram_point(proc_dur).attributes or {})[ERROR_TYPE] == error_type

        assert histogram_point(proc_dur).count == 1
        assert histogram_point(proc_dur).sum == IsFloat

        assert histogram_point(pub_dur).count == 1
        assert histogram_point(pub_dur).sum == IsFloat

    async def test_subscriber_create_publish_process_span(
        self,
        queue: str,
        mock: MagicMock,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            mock(m)
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        create, publish, process = self.get_spans(trace_exporter)
        assert create.context is not None
        parent_span_id = create.context.span_id

        self.assert_span(create, Action.CREATE, queue, msg)
        self.assert_span(publish, Action.PUBLISH, queue, msg, parent_span_id)
        self.assert_span(process, Action.PROCESS, queue, msg, parent_span_id)

        mock.assert_called_once_with(msg)

    async def test_chain_subscriber_publisher(
        self,
        queue: str,
        mock: MagicMock,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))

        first_queue = queue
        second_queue = queue + "2"

        args, kwargs = self.get_subscriber_params(first_queue)

        @broker.subscriber(*args, **kwargs)
        @broker.publisher(second_queue)
        async def handler1(m: Any) -> Any:
            return m

        args2, kwargs2 = self.get_subscriber_params(second_queue)

        @broker.subscriber(*args2, **kwargs2)
        async def handler2(m: Any) -> None:
            mock(m)
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        spans = self.get_spans(trace_exporter)
        create, pub1, proc1, pub2, proc2 = spans
        assert create.context is not None
        parent_span_id = create.context.span_id

        self.assert_span(create, Action.CREATE, first_queue, msg)
        self.assert_span(pub1, Action.PUBLISH, first_queue, msg, parent_span_id)
        self.assert_span(proc1, Action.PROCESS, first_queue, msg, parent_span_id)
        assert proc1.context is not None
        self.assert_span(pub2, Action.PUBLISH, second_queue, msg, proc1.context.span_id)
        self.assert_span(proc2, Action.PROCESS, second_queue, msg, parent_span_id)

        starts = [span.start_time for span in (create, pub1, proc1, pub2, proc2)]
        # strictly increasing, and every span has started
        assert starts == sorted(set(filter(None, starts)))

        mock.assert_called_once_with(msg)

    @pytest.mark.flaky(reruns=3, reruns_delay=1)
    async def test_no_trace_context_create_process_span(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))
        broker_without_middlewares = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker, broker_without_middlewares:
            await broker.start()
            await broker_without_middlewares.start()

            broker.config.broker_config.middlewares = ()
            tasks = (
                asyncio.create_task(broker_without_middlewares.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        create, process = self.get_spans(trace_exporter)
        assert create.context is not None
        parent_span_id = create.context.span_id

        self.assert_span(create, Action.CREATE, queue, msg)
        self.assert_span(process, Action.PROCESS, queue, msg, parent_span_id)

    async def test_metrics(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(meter_provider=meter_provider)
        broker = self.get_broker(middlewares=(mid,))

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            mock(m)
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        metrics = self.get_metrics(metric_reader)

        self.assert_metrics(metrics)
        mock.assert_called_once_with(msg)

    async def test_error_metrics(
        self,
        queue: str,
        mock: MagicMock,
        meter_provider: MeterProvider,
        metric_reader: InMemoryMetricReader,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(meter_provider=meter_provider)
        broker = self.get_broker(middlewares=(mid,))
        expected_value_type = "ValueError"

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            try:
                raise ValueError
            finally:
                mock(m)
                event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        metrics = self.get_metrics(metric_reader)

        self.assert_metrics(metrics, error_type=expected_value_type)
        mock.assert_called_once_with(msg)

    async def test_span_in_context(
        self,
        queue: str,
        mock: MagicMock,
        tracer_provider: TracerProvider,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,), apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(m: Any, span: CurrentSpan) -> None:
            mock(m, span_is_current=span is get_current_span())
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        mock.assert_called_once_with(msg, span_is_current=True)

    async def test_get_baggage(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class()
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        expected_baggage = {"foo": "bar"}

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler1(m: Any, baggage: CurrentBaggage) -> None:
            mock(
                m,
                foo=baggage.get("foo"),
                baggage=baggage.get_all(),
                batch=baggage.get_all_batch(),
                repr=repr(baggage),
            )
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(
                    broker.publish(
                        msg,
                        queue,
                        headers=Baggage({"foo": "bar"}).to_headers(),
                    ),
                ),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        mock.assert_called_once_with(
            msg,
            foo="bar",
            baggage=expected_baggage,
            batch=[],
            repr=repr(expected_baggage),
        )

    async def test_clear_baggage(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class()
        broker = self.get_broker(middlewares=(mid,), apply_types=True)

        first_queue = queue + "1"
        second_queue = queue + "2"

        args, kwargs = self.get_subscriber_params(first_queue)

        @broker.subscriber(*args, **kwargs)
        @broker.publisher(second_queue)
        async def handler1(m: Any, baggage: CurrentBaggage) -> Any:
            baggage.clear()
            mock.cleared(baggage.get_all())
            return m

        args2, kwargs2 = self.get_subscriber_params(second_queue)

        @broker.subscriber(*args2, **kwargs2)
        async def handler2(m: Any, baggage: CurrentBaggage) -> None:
            mock(m, baggage=baggage.get_all())
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(
                    broker.publish(
                        msg,
                        first_queue,
                        headers=Baggage({"foo": "bar"}).to_headers(),
                    ),
                ),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        assert mock.mock_calls == [call.cleared({}), call(msg, baggage={})]

    async def test_modify_baggage(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class()
        broker = self.get_broker(middlewares=(mid,), apply_types=True)
        expected_baggage = {"baz": "bar", "bar": "baz"}

        first_queue = queue + "1"
        second_queue = queue + "2"

        args, kwargs = self.get_subscriber_params(first_queue)

        @broker.subscriber(*args, **kwargs)
        @broker.publisher(second_queue)
        async def handler1(m: Any, baggage: CurrentBaggage) -> Any:
            baggage.set("bar", "baz")
            baggage.set("baz", "bar")
            baggage.remove("foo")
            return m

        args2, kwargs2 = self.get_subscriber_params(second_queue)

        @broker.subscriber(*args2, **kwargs2)
        async def handler2(m: Any, baggage: CurrentBaggage) -> None:
            mock(m, baggage=baggage.get_all())
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(
                    broker.publish(
                        msg,
                        first_queue,
                        headers=Baggage({"foo": "bar"}).to_headers(),
                    ),
                ),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        mock.assert_called_once_with(msg, baggage=expected_baggage)

    async def test_get_baggage_from_headers(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class()
        broker = self.get_broker(middlewares=(mid,), apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        expected_baggage = {"foo": "bar", "bar": "baz"}

        ctx = context.Context()
        for key, value in expected_baggage.items():
            ctx = baggage.set_baggage(key, value, context=ctx)

        propagator = W3CBaggagePropagator()
        headers: dict[str, Any] = {}
        propagator.inject(headers, context=ctx)

        @broker.subscriber(*args, **kwargs)
        async def handler() -> None:
            mock(Baggage.from_headers(headers).get_all())
            event.set()

        broker = self.patch_broker(broker)
        msg = "start"

        async with broker:
            await broker.start()
            tasks = (
                asyncio.create_task(broker.publish(msg, queue, headers=headers)),
                asyncio.create_task(event.wait()),
            )
            await asyncio.wait(tasks, timeout=self.timeout)

        mock.assert_called_once_with(expected_baggage)

    async def test_correct_finalize_tokens(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
        tracer_provider: TracerProvider,
    ) -> None:
        class CaptureExceptionMiddleware(BaseMiddleware):
            target_taken = False

            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.is_target = self.msg is not None and not self.target_taken
                if self.is_target:
                    type(self).target_taken = True

            async def after_processed(
                self,
                exc_type: type[BaseException] | None = None,
                exc_val: BaseException | None = None,
                exc_tb: TracebackType | None = None,
            ) -> Any:
                if self.is_target:
                    mock(exc_val)
                    event.set()

                return await super().after_processed(exc_type, exc_val, exc_tb)

        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(
            middlewares=(mid, CaptureExceptionMiddleware),
            apply_types=True,
        )

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        @broker.publisher(f"{queue}-out1")
        @broker.publisher(f"{queue}-out2")
        async def handler(msg: str) -> str:
            return f"handled:{msg}"

        async with broker:
            await broker.start()
            await broker.publish("msg", queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with(None)


def counter_point(metric: Metric) -> NumberDataPoint:
    point = metric.data.data_points[0]
    assert isinstance(point, NumberDataPoint)
    return point


def histogram_point(metric: Metric) -> HistogramDataPoint:
    point = metric.data.data_points[0]
    assert isinstance(point, HistogramDataPoint)
    return point
