from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager
from typing import Any, TypeVar, overload

import pytest
import zmq.asyncio
from typing_extensions import override

from faststream.message import StreamMessage
from faststream.zmq import PubSubRouter, TestZMQBroker, ZMQBroker
from faststream.zmq.fastapi import ZMQRouter
from tests.brokers.base.basic import BaseTestcaseConfig

RouterT = TypeVar("RouterT")


class ZMQTestcaseConfig(BaseTestcaseConfig[ZMQBroker]):
    supports_cancel_ack_skip = False
    use_test_broker = False
    topic: str
    context: zmq.asyncio.Context | None = None

    @pytest.fixture(autouse=True)
    def setup_topic(self, queue: str) -> None:
        self.topic = queue

    @pytest.fixture()
    def queue(self, queue: str) -> str:
        return f"inproc://{queue}"

    def get_broker(self, apply_types: bool = True, **kwargs: Any) -> ZMQBroker:
        kwargs.setdefault("zmq_context", self.context)
        return ZMQBroker(
            apply_types=apply_types,
            **kwargs,
        )

    @staticmethod
    def is_json_message(message: StreamMessage[Any]) -> bool:
        return bytes(message.body).startswith(b"{")

    @overload
    def get_router(
        self, endpoint: str | None = None, /, **kwargs: Any
    ) -> PubSubRouter: ...

    @overload
    def get_router(
        self, router: type[RouterT], endpoint: str, /, **kwargs: Any
    ) -> RouterT: ...

    @override
    def get_router(
        self,
        router: type[Any] | str | None = None,
        endpoint: str | None = None,
        /,
        **kwargs: Any,
    ) -> Any:
        if isinstance(router, type):
            return router(endpoint, **kwargs)
        return PubSubRouter(self.topic if router is None else router, **kwargs)

    def get_fastapi_router(self, **kwargs: Any) -> "ZMQRouter":
        kwargs.setdefault("zmq_context", self.context)
        return ZMQRouter(**kwargs)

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
        if self.use_test_broker or kwargs:
            return TestZMQBroker(*brokers, **kwargs)
        return super().patch_broker(*brokers)


class ZMQConnectedTestcaseConfig(ZMQTestcaseConfig):
    context: zmq.asyncio.Context

    @pytest.fixture(autouse=True)
    def setup_context(self) -> Iterator[None]:
        with zmq.asyncio.Context() as context:
            self.context = context
            yield


class ZMQMemoryTestcaseConfig(ZMQTestcaseConfig):
    use_test_broker = True

    @pytest.fixture(autouse=True)
    def setup_context(self, request: pytest.FixtureRequest) -> Iterator[None]:
        if request.node.get_closest_marker("connected"):
            with zmq.asyncio.Context() as context:
                self.context = context
                yield
        else:
            yield
