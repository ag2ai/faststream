import pytest

from tests.brokers.base.connection import BrokerConnectionTestcase

from .basic import KafkaTestcaseConfig


@pytest.mark.kafka()
@pytest.mark.connected()
class TestConnection(KafkaTestcaseConfig, BrokerConnectionTestcase):
    pass
