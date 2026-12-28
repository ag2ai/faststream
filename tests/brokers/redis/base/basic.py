from contextlib import AbstractAsyncContextManager
from typing import Any, TypeVar, overload

from typing_extensions import override

from faststream.redis import RedisBroker, RedisRouter, TestRedisBroker
from tests.brokers.base.basic import BaseTestcaseConfig

_BrokerT = TypeVar("_BrokerT", bound=RedisBroker)


class BaseRedisTestcaseConfig(BaseTestcaseConfig[_BrokerT]):
    supports_cancel_ack_skip = False

    def get_router(self, **kwargs: Any) -> RedisRouter:
        return RedisRouter(**kwargs)


class BaseRedisMemoryTestcaseConfig(BaseRedisTestcaseConfig[_BrokerT]):
    @overload
    def patch_broker(
        self, brokers: _BrokerT, **kwargs: Any
    ) -> AbstractAsyncContextManager[_BrokerT]: ...

    @overload
    def patch_broker(
        self, *brokers: _BrokerT, **kwargs: Any
    ) -> AbstractAsyncContextManager[tuple[_BrokerT, ...]]: ...

    @override
    def patch_broker(self, *brokers: _BrokerT, **kwargs: Any) -> Any:
        return TestRedisBroker(*brokers, **kwargs)
