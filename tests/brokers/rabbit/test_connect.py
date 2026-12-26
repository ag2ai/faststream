from typing import Any

import pytest

from faststream.security import SASLPlaintext
from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import RabbitTestcaseConfig


@pytest.mark.connected()
@pytest.mark.rabbit()
class TestConnection(RabbitTestcaseConfig, BrokerConnectionTestcase):
    @pytest.mark.asyncio()
    async def test_connect_handover_config_to_init(
        self,
        settings: Any,
    ) -> None:
        broker = self.get_broker(
            security=SASLPlaintext(
                username=settings.login,
                password=settings.password,
            ),
        )
        connection = await broker.connect()
        assert not connection.is_closed
        await broker.stop()
