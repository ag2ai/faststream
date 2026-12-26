from typing import Any

import pytest

from .basic import BaseTestcaseConfig


class BrokerConnectionTestcase(BaseTestcaseConfig[Any]):
    async def ping(self, broker: Any) -> bool:
        is_alive: bool = await broker.ping(timeout=5.0)
        return is_alive

    @pytest.mark.asyncio()
    async def test_stop_before_start(self) -> None:
        br = self.get_broker()
        assert br._connection is None
        await br.stop()
        assert not br.running

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_connect(self) -> None:
        broker = self.get_broker()
        await broker.connect()
        assert await self.ping(broker)
        await broker.stop()
