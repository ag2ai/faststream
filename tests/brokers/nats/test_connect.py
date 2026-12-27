from unittest.mock import MagicMock

import pytest
from nats.errors import Error

from faststream.nats.broker.broker import UNRECOVERABLE_CONNECT_ERRORS
from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import NatsTestcaseConfig


@pytest.mark.nats()
class TestConnection(NatsTestcaseConfig, BrokerConnectionTestcase):
    def test_js_options(self, mock: MagicMock) -> None:
        broker = self.get_broker(js_options={"prefix": "test"})
        broker.config.connect(mock)
        mock.jetstream.assert_called_once_with(prefix="test")

    @pytest.mark.asyncio()
    @pytest.mark.parametrize("reason", UNRECOVERABLE_CONNECT_ERRORS)
    async def test_unrecoverable_connect_error_fails_fast(self, reason: str) -> None:
        broker = self.get_broker()
        error_cb = broker._connection_kwargs["error_cb"]

        with pytest.raises(Error):
            await error_cb(Error(f"nats: '{reason.title()}'"))

    @pytest.mark.asyncio()
    async def test_recoverable_connect_error_does_not_raise(self) -> None:
        broker = self.get_broker()
        error_cb = broker._connection_kwargs["error_cb"]

        await error_cb(Error("nats: 'Slow Consumer'"))
