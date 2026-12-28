import pytest

from tests.brokers.base.codec import CodecTestcase

from .basic import RedisSentinelMemoryTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestCodec(RedisSentinelMemoryTestcaseConfig, CodecTestcase):
    pass
