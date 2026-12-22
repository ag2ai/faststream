import pytest
from prometheus_client import CollectorRegistry

from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.prometheus import ZMQPrometheusMiddleware

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestMessagingMetrics:
    async def test_metrics_for_success_and_error(self) -> None:
        registry = CollectorRegistry()
        broker = ZMQBroker(
            endpoint_aliases={"a": "inproc://a"},
            middlewares=[ZMQPrometheusMiddleware(registry=registry)],
        )

        @broker.subscriber("a")
        async def handle(value: str) -> None:
            if value == "error":
                msg = "failure"
                raise ValueError(msg)

        async with TestZMQBroker(broker) as client:
            await client.publish("hello", "a")
            with pytest.raises(ValueError, match="failure"):
                await client.publish("error", "a")
        samples = [sample for metric in registry.collect() for sample in metric.samples]
        assert any(
            sample.name.endswith("_total") and sample.value > 0 for sample in samples
        )
        assert any("exception" in sample.name and sample.value > 0 for sample in samples)
        assert all("hello" not in str(sample.labels) for sample in samples)
