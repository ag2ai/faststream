from collections.abc import Sequence
from typing import Any

from faststream.redis import RedisSentinelBroker
from tests.brokers.redis.base.basic import (
    BaseRedisMemoryTestcaseConfig,
    BaseRedisTestcaseConfig,
)

SENTINELS = (("127.0.0.1", 26379),)
MASTER_NAME = "faststream"


class RedisSentinelTestcaseConfig(BaseRedisTestcaseConfig[RedisSentinelBroker]):
    def get_broker(
        self,
        apply_types: bool = False,
        *,
        sentinels: Sequence[tuple[str, int]] = SENTINELS,
        sentinel_master_name: str = MASTER_NAME,
        **kwargs: Any,
    ) -> RedisSentinelBroker:
        return RedisSentinelBroker(
            sentinels=sentinels,
            sentinel_master_name=sentinel_master_name,
            apply_types=apply_types,
            **kwargs,
        )


class RedisSentinelMemoryTestcaseConfig(
    RedisSentinelTestcaseConfig, BaseRedisMemoryTestcaseConfig[RedisSentinelBroker]
): ...
