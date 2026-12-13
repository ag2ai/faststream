import asyncio
from collections.abc import Callable, Iterator
from contextlib import AbstractAsyncContextManager
from typing import Any
from unittest.mock import MagicMock

import pytest
from opentelemetry.attributes import BoundedAttributes
from opentelemetry.sdk.trace import Span, SpanLimits, TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes as SpanAttr
from opentelemetry.trace import SpanKind

from faststream.opentelemetry.consts import (
    MESSAGING_DESTINATION_PUBLISH_NAME,
    MessageAction as Action,
)
from faststream.opentelemetry.middleware import TelemetryMiddleware
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.opentelemetry.basic import TelemetrySpanTestcase


@pytest.mark.asyncio()
class BatchDestinationCase(TelemetrySpanTestcase, BaseTestcaseConfig[Any]):
    telemetry_middleware_class: Callable[..., TelemetryMiddleware[Any]]
    topic_class: Callable[..., Any]
    test_broker_class: Callable[..., AbstractAsyncContextManager[Any]]

    @staticmethod
    def record_value(record: Any) -> bytes:
        raise NotImplementedError

    @pytest.fixture()
    def tracer_provider(self, max_attributes: int | None) -> Iterator[TracerProvider]:
        provider = TracerProvider(
            span_limits=SpanLimits(max_span_attributes=max_attributes),
        )
        try:
            yield provider
        finally:
            provider.shutdown()

    @pytest.fixture()
    def max_attributes(self) -> int | None:
        return None

    def process_span(self, trace_exporter: InMemorySpanExporter) -> Span:
        span = next(
            span
            for span in self.get_spans(trace_exporter)
            if (span.attributes or {}).get(SpanAttr.MESSAGING_OPERATION) == Action.PROCESS
        )
        assert span.kind is SpanKind.CONSUMER
        return span

    def collect_records_across_polls(
        self,
        subscriber: Any,
        count: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        get_msg = subscriber.get_msg

        async def collect(_: object, *args: Any, **kwargs: Any) -> tuple[Any, ...]:
            records: list[Any] = []
            # Polls can split records across partitions. Numbered payloads recover publish order.
            while len(records) < count:
                records.extend(await get_msg(*args, **kwargs) or ())
            return tuple(sorted(records, key=self.record_value))

        monkeypatch.setattr(type(subscriber), "get_msg", collect)

    async def test_singleton_batch_exports_both_topic_keys(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker: Any = self.get_broker(middlewares=(middleware,), apply_types=True)
        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        async with self.test_broker_class(broker) as br:
            await br.start()
            await br.publish_batch(0, topic=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with([0])
        attrs = self.process_span(trace_exporter).attributes or {}
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert attrs[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

    @pytest.mark.parametrize("max_attributes", (pytest.param(2, id="two-slots"),))
    async def test_batch_with_two_attribute_slots_preserves_attribute_priority(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker: Any = self.get_broker(middlewares=(middleware,), apply_types=True)
        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        async with self.test_broker_class(broker) as br:
            await br.start()
            await br.publish_batch(0, 1, topic=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with([0, 1])
        span = next(
            span
            for span in self.get_spans(trace_exporter)
            if span.name == f"{queue} process"
        )
        attrs = span.attributes or {}

        # SDK versions differ on which end of the attribute list they drop.
        expected = BoundedAttributes(
            2,
            {
                SpanAttr.MESSAGING_SYSTEM: "kafka",
                SpanAttr.MESSAGING_MESSAGE_ID: "unused",
                MESSAGING_DESTINATION_PUBLISH_NAME: queue,
                SpanAttr.MESSAGING_OPERATION: Action.PROCESS,
            },
        )
        assert span.kind is SpanKind.CONSUMER
        assert attrs.keys() == expected.keys()
        assert attrs.get(MESSAGING_DESTINATION_PUBLISH_NAME) == expected.get(
            MESSAGING_DESTINATION_PUBLISH_NAME
        )
        assert attrs.get(SpanAttr.MESSAGING_OPERATION) == expected.get(
            SpanAttr.MESSAGING_OPERATION
        )

    @pytest.mark.connected()
    async def test_same_topic_across_partitions_exports_both_topic_keys(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker: Any = self.get_broker(middlewares=(middleware,), apply_types=True)
        other_topic = f"{queue}-other"
        args, kwargs = self.get_subscriber_params(
            self.topic_class(queue, num_partitions=2),
            self.topic_class(other_topic),
            batch=True,
            group_id=queue,
        )
        subscriber = broker.subscriber(*args, **kwargs)

        @subscriber  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        self.collect_records_across_polls(subscriber, 2, monkeypatch)

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish(0, topic=queue, partition=0)
            await br.publish(1, topic=queue, partition=1)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with([0, 1])
        attrs = self.process_span(trace_exporter).attributes or {}
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert attrs[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

    @pytest.mark.connected()
    async def test_mixed_topic_batch_omits_canonical_topic(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker: Any = self.get_broker(middlewares=(middleware,), apply_types=True)
        other_topic = f"{queue}-other"
        args, kwargs = self.get_subscriber_params(
            self.topic_class(queue, num_partitions=2),
            self.topic_class(other_topic),
            batch=True,
            group_id=queue,
        )
        subscriber = broker.subscriber(*args, **kwargs)

        @subscriber  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        self.collect_records_across_polls(subscriber, 3, monkeypatch)

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish(0, topic=queue, partition=0)
            await br.publish(1, topic=other_topic, partition=0)
            await br.publish(2, topic=queue, partition=1)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with([0, 1, 2])
        attrs = self.process_span(trace_exporter).attributes or {}
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert SpanAttr.MESSAGING_DESTINATION_NAME not in attrs
