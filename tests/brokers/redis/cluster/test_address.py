import pytest

from tests.brokers.base.address import AddressPublisherDeliveryTestcase

from .basic import (
    RedisClusterMemoryTestcaseConfig,
    RedisClusterTestcaseConfig,
)


@pytest.mark.redis_cluster()
class TestAddressDelivery(
    RedisClusterMemoryTestcaseConfig, AddressPublisherDeliveryTestcase
):
    pass


@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestAddressDeliveryReal(
    RedisClusterTestcaseConfig, AddressPublisherDeliveryTestcase
):
    pass
