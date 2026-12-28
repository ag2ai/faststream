from typing import Any

from faststream.redis import RedisBroker
from tests.brokers.redis.base.basic import (
    BaseRedisMemoryTestcaseConfig,
    BaseRedisTestcaseConfig,
)


class RedisTestcaseConfig(BaseRedisTestcaseConfig[RedisBroker]):
    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> RedisBroker:
        return RedisBroker(apply_types=apply_types, **kwargs)


class RedisMemoryTestcaseConfig(
    RedisTestcaseConfig, BaseRedisMemoryTestcaseConfig[RedisBroker]
): ...
