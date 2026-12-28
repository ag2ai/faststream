import pytest

from tests.brokers.base.address import AddressPublisherDeliveryTestcase

from .basic import RedisSentinelMemoryTestcaseConfig, RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
class TestAddressDelivery(
    RedisSentinelMemoryTestcaseConfig, AddressPublisherDeliveryTestcase
):
    pass


@pytest.mark.connected()
@pytest.mark.redis_sentinel()
class TestAddressDeliveryReal(
    RedisSentinelTestcaseConfig, AddressPublisherDeliveryTestcase
):
    pass
