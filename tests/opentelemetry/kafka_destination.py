import asyncio
from collections.abc import Callable, Iterator
from contextlib import AbstractAsyncContextManager
from typing import Any
from unittest.mock import MagicMock

import pytest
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

        attributes = span.attributes or {}
        assert attributes[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert attributes[SpanAttr.MESSAGING_DESTINATION_NAME] == queue

    @pytest.mark.parametrize(
        ("destinations", "max_attributes"),
        (
            pytest.param(((0, 0), (1, 0), (0, 1)), None, id="mixed-topics"),
            pytest.param(((0, 0), (0, 0)), 2, id="two-attribute-slots"),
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
        crosses_partitions = len(set(destinations)) > 1
        topics = (queue, f"{queue}-other")
        subscriber_topics: tuple[object, ...]
        if crosses_partitions:
            subscriber_topics = (
                self.topic_class(queue, num_partitions=2),
                self.topic_class(topics[1]),
            )
            broker_context = self.patch_broker(broker)
        else:
            subscriber_topics = (queue,)
            broker_context = self.test_broker_class(broker)

        args, kwargs = self.get_subscriber_params(
            *subscriber_topics,
            batch=True,
            group_id=queue,
        )
        subscriber = broker.subscriber(*args, **kwargs)

        @subscriber  # type: ignore[untyped-decorator]
        async def handler(body: list[int]) -> None:
            mock(body)
            event.set()

        if crosses_partitions:
            get_msg = subscriber.get_msg

            async def collect_published_records(
                _: object, *args: Any, **kwargs: Any
            ) -> tuple[Any, ...]:
                records: list[Any] = []
                # A poll can return partial results. The numbered payloads restore
                # publish order across partitions so the foreign topic stays in the middle.
                while len(records) < len(destinations):
                    records.extend(await get_msg(*args, **kwargs) or ())
                return tuple(sorted(records, key=self.record_value))

            monkeypatch.setattr(type(subscriber), "get_msg", collect_published_records)

        async with broker_context as br:
            await br.start()
            if crosses_partitions:
                for index, (topic_index, partition) in enumerate(destinations):
                    await br.publish(
                        index, topic=topics[topic_index], partition=partition
                    )
            else:
                await br.publish_batch(*range(len(destinations)), topic=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with(list(range(len(destinations))))
        span = next(
            span
            for span in self.get_spans(trace_exporter)
            if (span.attributes or {}).get(SpanAttr.MESSAGING_OPERATION) == Action.PROCESS
        )
        assert span.kind is SpanKind.CONSUMER
        return span
