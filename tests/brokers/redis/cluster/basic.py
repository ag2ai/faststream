from typing import Any

from faststream.redis import RedisClusterBroker
from tests.brokers.redis.base.basic import (
    BaseRedisMemoryTestcaseConfig,
    BaseRedisTestcaseConfig,
)


class RedisClusterTestcaseConfig(BaseRedisTestcaseConfig[RedisClusterBroker]):
    def get_broker(
        self,
        apply_types: bool = False,
        url: str = "redis://127.0.0.1:7001",
        **kwargs: Any,
    ) -> RedisClusterBroker:
        return RedisClusterBroker(url=url, apply_types=apply_types, **kwargs)


class RedisClusterMemoryTestcaseConfig(
    RedisClusterTestcaseConfig, BaseRedisMemoryTestcaseConfig[RedisClusterBroker]
): ...
