import pytest
from redis.asyncio import BlockingConnectionPool

from faststream.redis import RedisBroker
from faststream.redis.configs import RedisConnectionState
from tests.brokers.redis.base.config import RedisConfigTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.redis()
class TestConfig(RedisTestcaseConfig, RedisConfigTestcase): ...


@pytest.mark.redis()
@pytest.mark.asyncio()
async def test_connection_pool_class() -> None:
    broker = RedisBroker(max_connections=2, connection_pool_class=BlockingConnectionPool)
    connection = broker.config.broker_config.connection
    assert isinstance(connection, RedisConnectionState)

    client = await connection.connect()
    try:
        pool = client.connection_pool
        assert isinstance(pool, BlockingConnectionPool)
        assert pool.max_connections == 2
    finally:
        await connection.disconnect()
