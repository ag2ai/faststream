from collections.abc import Callable, Iterator
from typing import Any
from unittest.mock import AsyncMock

import pytest
from dirty_equals import IsPartialDict
from opentelemetry.sdk.trace import SpanLimits, TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes as SpanAttr
from opentelemetry.trace import SpanKind

from faststream import ContextRepo
from faststream.message import StreamMessage
from faststream.opentelemetry.consts import (
    MESSAGING_DESTINATION_PUBLISH_NAME,
    MessageAction as Action,
)
from faststream.opentelemetry.middleware import TelemetryMiddleware
from tests.opentelemetry.basic import TelemetrySpanTestcase


@pytest.mark.asyncio()
class BatchDestinationCase(TelemetrySpanTestcase):
    telemetry_middleware_class: Callable[..., TelemetryMiddleware[Any]]

    @staticmethod
    def make_record(topic: str, partition: int) -> object:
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
        ("topics", "max_attributes", "expected_topic"),
        (
            pytest.param(("orders", "orders"), 2, None, id="two-attribute-slots"),
            pytest.param(("orders", "orders"), None, "orders", id="same-topic"),
            pytest.param(("orders", "payments", "orders"), None, None, id="mixed-topics"),
            pytest.param(("orders",), None, "orders", id="singleton"),
        ),
    )
    async def test_batch_consume_destination(
        self,
        topics: tuple[str, ...],
        expected_topic: str | None,
        context: ContextRepo,
        async_mock: AsyncMock,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        records = tuple(
            self.make_record(topic, partition) for partition, topic in enumerate(topics)
        )
        message = StreamMessage(
            raw_message=records,
            body=[b"x"] * len(records),
            batch_headers=[{} for _ in records],
        )
        middleware = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        async with middleware(records, context=context) as scope:
            await scope.consume_scope(async_mock, message)

        (span,) = (
            span
            for span in self.get_spans(trace_exporter)
            if (span.attributes or {}).get(SpanAttr.MESSAGING_OPERATION) == Action.PROCESS
        )
        assert span.kind is SpanKind.CONSUMER
        attrs = span.attributes or {}
        if expected_topic is None:
            assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == "orders"
            assert SpanAttr.MESSAGING_DESTINATION_NAME not in attrs
        else:
            assert dict(attrs) == IsPartialDict({
                MESSAGING_DESTINATION_PUBLISH_NAME: "orders",
                SpanAttr.MESSAGING_DESTINATION_NAME: expected_topic,
            })
