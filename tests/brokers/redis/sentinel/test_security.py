import ssl
from unittest.mock import patch

import pytest
from dirty_equals import IsPartialDict
from redis.asyncio.sentinel import Sentinel
from redis.exceptions import ConnectionError as RedisConnectionError

from faststream.security import BaseSecurity, SASLPlaintext

from .basic import RedisSentinelTestcaseConfig


@pytest.mark.redis_sentinel()
@pytest.mark.asyncio()
class TestSecurity(RedisSentinelTestcaseConfig):
    @pytest.mark.parametrize(
        ("url", "security"),
        (
            pytest.param("rediss://localhost", None, id="url"),
            pytest.param("redis://localhost", BaseSecurity(use_ssl=True), id="security"),
            pytest.param(
                "redis://localhost",
                SASLPlaintext("user", "secret", ssl_context=ssl.create_default_context()),
                id="credentials-and-context",
            ),
        ),
    )
    async def test_tls_preserves_sentinel_discovery(
        self, url: str, security: BaseSecurity | None
    ) -> None:
        async with self.get_broker(url=url, security=security) as broker:
            client = await broker.connect()
            # Stop at the socket boundary so the real pool has to discover the master.
            with (
                patch.object(Sentinel, "discover_master", return_value=("primary", 6380)),
                patch(
                    "asyncio.open_connection",
                    side_effect=ConnectionRefusedError("test socket"),
                ) as connect,
                pytest.raises(RedisConnectionError, match="test socket"),
            ):
                await client.ping()

            kwargs = connect.call_args.kwargs
            assert kwargs == IsPartialDict({"host": "primary", "port": 6380})
            assert kwargs["ssl"]
            if isinstance(security, SASLPlaintext):
                assert kwargs["ssl"] is security.ssl_context
                assert client.connection_pool.connection_kwargs == IsPartialDict({
                    "username": "user",
                    "password": "secret",
                })
