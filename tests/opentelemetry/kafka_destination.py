import asyncio
from collections.abc import Callable, Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from dirty_equals import IsPartialDict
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
@pytest.mark.connected()
class BatchDestinationCase(TelemetrySpanTestcase, BaseTestcaseConfig[Any]):
    telemetry_middleware_class: Callable[..., TelemetryMiddleware[Any]]
    topic_class: Callable[..., Any]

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

    @pytest.mark.parametrize(
        ("destinations", "max_attributes"),
        (
            pytest.param(((0, 0), (0, 1)), None, id="same-topic"),
            pytest.param(((0, 0),), None, id="singleton"),
        ),
    )
    async def test_batch_exports_canonical_destination(
        self,
        destinations: tuple[tuple[int, int], ...],
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        span = await self.publish_and_get_process_span(
            destinations,
            queue,
            mock,
            event,
            monkeypatch,
            tracer_provider,
            trace_exporter,
        )

        assert dict(span.attributes or {}) == IsPartialDict({
            MESSAGING_DESTINATION_PUBLISH_NAME: queue,
            SpanAttr.MESSAGING_DESTINATION_NAME: queue,
        })

    @pytest.mark.parametrize(
        ("destinations", "max_attributes"),
        (
            pytest.param(((0, 0), (1, 0), (0, 1)), None, id="mixed-topics"),
            pytest.param(((0, 0), (0, 1)), 2, id="two-attribute-slots"),
        ),
    )
    async def test_batch_keeps_only_legacy_destination(
        self,
        destinations: tuple[tuple[int, int], ...],
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        span = await self.publish_and_get_process_span(
            destinations,
            queue,
            mock,
            event,
            monkeypatch,
            tracer_provider,
            trace_exporter,
        )

        attrs = span.attributes or {}
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert SpanAttr.MESSAGING_DESTINATION_NAME not in attrs

    async def publish_and_get_process_span(
        self,
        destinations: tuple[tuple[int, int], ...],
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> Span:
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker: Any = self.get_broker(middlewares=(middleware,), apply_types=True)
        topics = (queue, f"{queue}-other")
        args, kwargs = self.get_subscriber_params(
            self.topic_class(topics[0], num_partitions=2),
            self.topic_class(topics[1]),
            batch=True,
            group_id=queue,
        )
        subscriber = broker.subscriber(*args, **kwargs)

        @subscriber  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        get_msg = subscriber.get_msg

        async def get_ordered_batch(
            _: object, *args: Any, **kwargs: Any
        ) -> tuple[Any, ...]:
            records: list[Any] = []
            # Kafka can return partial polls and does not order records across partitions.
            while len(records) < len(destinations):
                records.extend(await get_msg(*args, **kwargs) or ())
            return tuple(sorted(records, key=self.record_value))

        monkeypatch.setattr(type(subscriber), "get_msg", get_ordered_batch)

        async with self.patch_broker(broker) as br:
            await br.start()
            for index, (topic_index, partition) in enumerate(destinations):
                await br.publish(index, topic=topics[topic_index], partition=partition)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with(list(range(len(destinations))))
        span = next(
            span
            for span in self.get_spans(trace_exporter)
            if (span.attributes or {}).get(SpanAttr.MESSAGING_OPERATION) == Action.PROCESS
        )
        assert span.kind is SpanKind.CONSUMER
        return span
