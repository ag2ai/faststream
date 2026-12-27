from contextlib import AbstractAsyncContextManager
from typing import Any, overload

from typing_extensions import override

from faststream.redis import (
    RedisBroker,
    RedisRouter,
    TestRedisBroker,
)
from tests.brokers.base.basic import BaseTestcaseConfig


class RedisTestcaseConfig(BaseTestcaseConfig[RedisBroker]):
    supports_cancel_ack_skip: bool = False

    def get_broker(
        self,
        apply_types: bool = False,
        **kwargs: Any,
    ) -> RedisBroker:
        return RedisBroker(apply_types=apply_types, **kwargs)

    def get_router(self, **kwargs: Any) -> RedisRouter:
        return RedisRouter(**kwargs)


class RedisMemoryTestcaseConfig(RedisTestcaseConfig):
    @overload
    def patch_broker(
        self,
        brokers: RedisBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[RedisBroker]: ...

    @overload
    def patch_broker(
        self,
        *brokers: RedisBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[tuple[RedisBroker, ...]]: ...

    @override
    def patch_broker(
        self,
        *brokers: RedisBroker,
        **kwargs: Any,
    ) -> Any:
        return TestRedisBroker(*brokers, **kwargs)
