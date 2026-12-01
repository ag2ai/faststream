from collections.abc import Sequence

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SpanExportResult,
    SpanExporter,
)
from prometheus_client import CollectorRegistry, start_http_server

registry = CollectorRegistry()

start_http_server(8001)


class EndedSpans(SpanProcessor):
    def __init__(self) -> None:
        self.count = 0

    def on_end(self, span: ReadableSpan) -> None:
        self.count += 1


class CountingExporter(SpanExporter):
    def __init__(self, exporter: SpanExporter) -> None:
        self._exporter = exporter
        self.count = 0

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        self.count += len(spans)
        return self._exporter.export(spans)

    def shutdown(self) -> None:
        self._exporter.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self._exporter.force_flush(timeout_millis)


ended_spans = EndedSpans()
exporter = CountingExporter(
    OTLPSpanExporter(endpoint="http://localhost:4318/v1/traces"),
)


def setup_otel() -> TracerProvider:

    resource = Resource.create(
        attributes={
            "service.name": "faststream-worker",
            "service.version": "1.0.0",
            "deployment.environment": "production",
        }
    )

    tracer_provider = TracerProvider(resource=resource)

    tracer_provider.add_span_processor(ended_spans)
    tracer_provider.add_span_processor(BatchSpanProcessor(exporter))

    trace.set_tracer_provider(tracer_provider)

    return tracer_provider


tracer_provider = setup_otel()


def spans_dropped() -> int:
    tracer_provider.force_flush()
    return ended_spans.count - exporter.count
