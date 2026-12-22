from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager
from typing import Any, overload

import pytest
import zmq.asyncio
from typing_extensions import override

from faststream.message import StreamMessage
from faststream.zmq import PubSubRouter, TestZMQBroker, ZMQBroker
from tests.brokers.base.basic import BaseTestcaseConfig


class ZMQTestcaseConfig(BaseTestcaseConfig[ZMQBroker]):
    supports_cancel_ack_skip = False
    topic: str
    context: zmq.asyncio.Context | None = None

    @pytest.fixture(autouse=True)
    def setup_topic(self, queue: str) -> None:
        self.topic = queue

    @pytest.fixture()
    def queue(self, queue: str) -> str:
        return f"inproc://{queue}"

    def get_broker(self, apply_types: bool = True, **kwargs: Any) -> ZMQBroker:
        return ZMQBroker(
            zmq_context=self.context,
            apply_types=apply_types,
            **kwargs,
        )

    @staticmethod
    def is_json_message(message: StreamMessage[Any]) -> bool:
        return bytes(message.body).startswith(b"{")

    def get_router(self, **kwargs: Any) -> PubSubRouter:
        return PubSubRouter(self.topic, **kwargs)


class ZMQConnectedTestcaseConfig(ZMQTestcaseConfig):
    @pytest.fixture(autouse=True)
    def setup_context(self) -> Iterator[None]:
        with zmq.asyncio.Context() as context:
            self.context = context
            yield


class ZMQMemoryTestcaseConfig(ZMQTestcaseConfig):
    @overload
    def patch_broker(
        self, brokers: ZMQBroker, **kwargs: Any
    ) -> AbstractAsyncContextManager[ZMQBroker]: ...

    @overload
    def patch_broker(
        self, *brokers: ZMQBroker, **kwargs: Any
    ) -> AbstractAsyncContextManager[tuple[ZMQBroker, ...]]: ...

    @override
    def patch_broker(self, *brokers: ZMQBroker, **kwargs: Any) -> Any:
        return TestZMQBroker(*brokers, **kwargs)
