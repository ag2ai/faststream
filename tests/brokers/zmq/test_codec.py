from contextlib import AbstractAsyncContextManager
from typing import Any, overload

import pytest
from typing_extensions import override

from faststream.zmq import PushPullRouter, TestZMQBroker, ZMQBroker
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.brokers.base.codec import CodecTestcase


class ZMQMemoryTestcaseConfig(BaseTestcaseConfig[ZMQBroker]):
    topic: str

    @pytest.fixture(autouse=True)
    def setup_topic(self, queue: str) -> None:
        self.topic = queue

    def get_broker(self, apply_types: bool = True, **kwargs: Any) -> ZMQBroker:
        return ZMQBroker(
            endpoint_aliases={self.topic: f"inproc://{self.topic}"},
            apply_types=apply_types,
            **kwargs,
        )

    def get_router(self, **kwargs: Any) -> PushPullRouter:
        return PushPullRouter(self.topic, **kwargs)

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


@pytest.mark.zmq()
class TestZMQCodec(ZMQMemoryTestcaseConfig, CodecTestcase):
    pass
