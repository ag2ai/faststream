from unittest.mock import patch

import pytest
from redis.exceptions import TimeoutError as RedisTimeoutError

from tests.brokers.base.connection import BrokerConnectionTestcase


class RedisConnectionTestcase(BrokerConnectionTestcase):
    @pytest.mark.asyncio()
    async def test_retry_stop_after_client_close_failure(self) -> None:
        broker = self.get_broker()
        async with broker:
            client = await broker.connect()
            assert await broker.ping()
            with (
                patch.object(client, "aclose", side_effect=RedisTimeoutError),
                pytest.raises(RedisTimeoutError),
            ):
                await broker.stop()

            assert await broker.ping()
            assert await broker.connect() is client

        assert not await broker.ping()
