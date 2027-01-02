import asyncio

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from faststream.zmq import ZMQPattern
from faststream.zmq.opentelemetry import ZMQTelemetryMiddleware
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestMessagingSpans(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "prefix",
        (pytest.param("orders.", id="prefixed"), pytest.param("", id="no-prefix")),
    )
    async def test_consumer_subscription(self, prefix: str) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        broker = self.get_broker(
            middlewares=[ZMQTelemetryMiddleware(tracer_provider=provider)]
        )
        router = broker.router("inproc://events", pattern=ZMQPattern.PUB_SUB)

        @router.subscriber(prefix)
        async def handle(body: str) -> None:
            pass

        try:
            topics = ["orders.1", "orders.2"]
            async with self.patch_broker(broker):
                for topic in topics:
                    await broker.publish("test", router.endpoint, topic=topic)
            spans = [
                s for s in exporter.get_finished_spans() if s.name.endswith(" process")
            ]
            assert [s.name for s in spans] == [f"{prefix} process"] * len(topics)
            assert [
                s.attributes[MESSAGING_DESTINATION_PUBLISH_NAME]
                for s in spans
                if s.attributes
            ] == topics
        finally:
            provider.shutdown()

    async def test_success_error_and_timeout_spans(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        middleware = ZMQTelemetryMiddleware(tracer_provider=provider)
        broker = self.get_broker(
            endpoint_aliases={"a": "inproc://a"}, middlewares=[middleware]
        )

        @broker.subscriber("a")
        async def handle(value: str) -> None:
            if value == "error":
                msg = "failure"
                raise ValueError(msg)

        try:
            async with self.patch_broker(broker) as client:
                await client.publish("hello", "a")
                with pytest.raises(ValueError, match="failure"):
                    await client.publish("error", "a")
            spans = exporter.get_finished_spans()
            assert any(s.status.status_code == StatusCode.ERROR for s in spans)
            assert all(s.attributes["messaging.system"] == "zmq" for s in spans)
        finally:
            provider.shutdown()

    async def test_telemetry_keeps_native_frames(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        broker = self.get_broker(
            endpoint_aliases={"a": "inproc://native"},
            middlewares=[ZMQTelemetryMiddleware(tracer_provider=provider)],
        )
        received: list[bytes] = []

        @broker.subscriber("a")
        async def handle(body: bytes) -> None:
            received.append(body)

        try:
            async with self.patch_broker(broker) as client:
                await client.publish(b"hello", "a")
            assert received == [b"hello"]
            assert exporter.get_finished_spans()
        finally:
            provider.shutdown()


class TestConnectedMessagingSpans(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_independent_traces_between_brokers_and_timeout(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        routes = {"a": "inproc://trace"}
        sender = self.get_broker(
            endpoint_aliases=routes,
            middlewares=[ZMQTelemetryMiddleware(tracer_provider=provider)],
        )
        receiver = self.get_broker(
            endpoint_aliases=routes,
            middlewares=[ZMQTelemetryMiddleware(tracer_provider=provider)],
        )
        done = asyncio.Event()

        @receiver.subscriber("a")
        async def handle(value: str) -> None:
            assert value == "hello"
            done.set()

        timeout_broker = self.get_broker(
            endpoint_aliases={"rpc": "tcp://127.0.0.1:1"},
            middlewares=[ZMQTelemetryMiddleware(tracer_provider=provider)],
        )
        try:
            await receiver.start()
            async with sender:
                await sender.publish("hello", "a")
                await asyncio.wait_for(done.wait(), 1)
            async with timeout_broker:
                with pytest.raises(asyncio.TimeoutError):
                    await timeout_broker.request("hello", "rpc", timeout=0.02)
            spans = exporter.get_finished_spans()
            application_spans = [s for s in spans if s.name.startswith("a ")]
            assert (
                len({
                    s.context.trace_id for s in application_spans if s.context is not None
                })
                == 2
            )
            assert any(s.status.status_code == StatusCode.ERROR for s in spans)
        finally:
            await receiver.stop()
            await sender.stop()
            await timeout_broker.stop()
            provider.shutdown()
