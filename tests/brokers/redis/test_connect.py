import pytest

from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import RedisTestcaseConfig
from .settings import Settings


@pytest.mark.connected()
@pytest.mark.redis()
class TestConnection(RedisTestcaseConfig, BrokerConnectionTestcase):
    @pytest.mark.asyncio()
    async def test_init_connect_by_raw_data(self, settings: Settings) -> None:
        async with self.get_broker(
            url="redis://localhost:63781",  # The explicit port overrides the URL port.
            port=settings.port,
        ) as broker:
            assert await self.ping(broker)
