import pytest

from tests.brokers.redis.base.connection import RedisConnectionTestcase

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
class TestConnection(RedisTestcaseConfig, RedisConnectionTestcase):
    @pytest.mark.asyncio()
    async def test_init_connect_by_raw_data(self) -> None:
        async with self.get_broker(
            url="redis://localhost:63781",  # The explicit port overrides the URL port.
            port=6379,
        ) as broker:
            assert await self.ping(broker)
