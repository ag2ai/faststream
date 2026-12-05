import asyncio
from contextlib import AbstractAsyncContextManager
from typing import Any, overload

from typing_extensions import override

from faststream.redis import (
    RedisClusterBroker,
    RedisRouter,
    TestRedisBroker,
)
from tests.brokers.base.basic import BaseTestcaseConfig

from .settings import SettingsCluster


async def assert_tasks_completed(
    done: set[asyncio.Task[Any]], pending: set[asyncio.Task[Any]]
) -> None:
    if pending:
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    for task in done:
        task.result()
    assert not pending, "Timed out waiting for publication and delivery"


class RedisClusterTestcaseConfig(BaseTestcaseConfig[RedisClusterBroker]):
    """Test config for ``RedisClusterBroker``.

    Connects to a real Redis Cluster.
    A single startup node is enough — the cluster auto-discovers the rest.
    """

    supports_cancel_ack_skip: bool = False

    def get_broker(
        self,
        apply_types: bool = False,
        *,
        url: str = SettingsCluster.url,
        **kwargs: Any,
    ) -> RedisClusterBroker:
        return RedisClusterBroker(
            url=url,
            apply_types=apply_types,
            **kwargs,
        )

    def get_router(self, **kwargs: Any) -> RedisRouter:
        return RedisRouter(**kwargs)


class RedisClusterMemoryTestcaseConfig(RedisClusterTestcaseConfig):
    @overload
    def patch_broker(
        self,
        brokers: RedisClusterBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[RedisClusterBroker]: ...

    @overload
    def patch_broker(
        self,
        *brokers: RedisClusterBroker,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[tuple[RedisClusterBroker, ...]]: ...

    @override
    def patch_broker(
        self,
        *brokers: RedisClusterBroker,
        **kwargs: Any,
    ) -> Any:
        return TestRedisBroker(*brokers, **kwargs)
