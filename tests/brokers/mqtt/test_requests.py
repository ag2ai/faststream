from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from faststream import BaseMiddleware
from faststream.mqtt import MQTTBroker, MQTTMessage
from tests.brokers.base.requests import RequestsTestcase

from .basic import MQTTMemoryTestcaseConfig, MQTTTestcaseConfig

_SKIP_V311 = "request/reply not supported in MQTT 3.1.1 without explicit reply_to"


class Mid(BaseMiddleware):
    async def consume_scope(
        self, call_next: Callable[[Any], Awaitable[Any]], msg: Any
    ) -> Any:
        msg.body *= 4
        return await call_next(msg)


@pytest.mark.asyncio()
class MQTTRequestsTestcase(RequestsTestcase):
    def get_middleware(self, **kwargs: Any) -> Any:
        return Mid

    def _skip_if_v311(self) -> None:
        if getattr(self, "version", "5.0") == "3.1.1":
            pytest.skip(_SKIP_V311)

    @pytest.mark.parametrize("mqtt_version", ("5.0",), indirect=True)
    @pytest.mark.parametrize("use_publisher", (False, True))
    async def test_request_explicit_reply_topic(
        self, queue: str, use_publisher: bool
    ) -> None:
        broker: MQTTBroker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue)
        reply_to = f"{queue}/reply"

        @broker.subscriber(queue)
        async def handler(msg: MQTTMessage) -> str:
            return msg.reply_to

        async with self.patch_broker(broker):
            await broker.start()
            if use_publisher:
                response = await publisher.request(
                    "request", reply_to=reply_to, timeout=self.timeout
                )
            else:
                response = await broker.request(
                    "request", queue, reply_to=reply_to, timeout=self.timeout
                )

        assert await response.decode() == reply_to
        assert response.raw_message.topic == reply_to

    async def test_request_timeout(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_request_timeout(queue)

    async def test_broker_base_request(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_broker_base_request(queue)

    async def test_publisher_base_request(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_publisher_base_request(queue)

    async def test_router_publisher_request(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_router_publisher_request(queue)

    async def test_broker_request_respect_middleware(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_broker_request_respect_middleware(queue)

    async def test_broker_publisher_request_respect_middleware(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_broker_publisher_request_respect_middleware(queue)

    async def test_router_publisher_request_respect_middleware(self, queue: str) -> None:
        self._skip_if_v311()
        await super().test_router_publisher_request_respect_middleware(queue)


@pytest.mark.connected()
@pytest.mark.mqtt()
class TestRealRequests(MQTTTestcaseConfig, MQTTRequestsTestcase):
    pass


@pytest.mark.mqtt()
class TestRequestTestClient(MQTTMemoryTestcaseConfig, MQTTRequestsTestcase):
    pass
