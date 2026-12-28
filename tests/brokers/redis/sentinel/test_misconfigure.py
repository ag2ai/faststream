import pytest
from redis.asyncio import BlockingConnectionPool

from faststream.exceptions import SetupError
from faststream.redis import RedisSentinelBroker
from tests.brokers.redis.base.misconfigure import (
    RedisDriverAnnotationsTestcase,
    RedisMisconfigureTestcase,
)

from .basic import (
    MASTER_NAME,
    SENTINELS,
    RedisSentinelMemoryTestcaseConfig,
    RedisSentinelTestcaseConfig,
)


@pytest.mark.redis_sentinel()
class TestMisconfigure(RedisSentinelTestcaseConfig, RedisMisconfigureTestcase):
    def test_requires_sentinels(self) -> None:
        with pytest.raises(SetupError, match="sentinels"):
            RedisSentinelBroker(sentinels=[], sentinel_master_name=MASTER_NAME)

    def test_requires_master_name(self) -> None:
        with pytest.raises(SetupError, match="sentinel_master_name"):
            RedisSentinelBroker(sentinels=SENTINELS)  # type: ignore[call-arg]

    def test_rejects_custom_connection_pool_class(self) -> None:
        with pytest.raises(SetupError, match=r"connection_pool_class.*not supported"):
            RedisSentinelBroker(
                sentinels=SENTINELS,
                sentinel_master_name=MASTER_NAME,
                connection_pool_class=BlockingConnectionPool,
            )


@pytest.mark.redis_sentinel()
class TestDriverAnnotations(
    RedisSentinelMemoryTestcaseConfig, RedisDriverAnnotationsTestcase
): ...
