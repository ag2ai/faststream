import ssl
import warnings
from unittest.mock import patch

import pytest
from dirty_equals import IsPartialDict

from faststream.security import BaseSecurity, SASLPlaintext

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestSecurity(RedisClusterTestcaseConfig):
    """TLS options from BaseSecurity must survive the incompatible-params filter."""

    def test_base_security_ssl_enabled(self) -> None:
        broker = self.get_broker(security=BaseSecurity(use_ssl=True))
        opts = broker.config.broker_config.connection._options
        assert opts.get("ssl") is True
        assert "connection_class" not in opts

    def test_base_security_no_ssl(self) -> None:
        broker = self.get_broker(security=BaseSecurity(use_ssl=False))
        opts = broker.config.broker_config.connection._options
        assert "ssl" not in opts

    def test_no_security_no_ssl(self) -> None:
        broker = self.get_broker()
        opts = broker.config.broker_config.connection._options
        assert "ssl" not in opts

    def test_ssl_context_not_supported_warns(self) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            ssl_context = ssl.create_default_context()

        with pytest.warns(RuntimeWarning, match="ssl_context"):
            broker = self.get_broker(
                security=BaseSecurity(ssl_context=ssl_context),
            )

        opts = broker.config.broker_config.connection._options
        assert opts.get("ssl") is True
        assert "ssl_context" not in opts

    def test_rediss_url_enables_ssl(self) -> None:
        broker = self.get_broker(url="rediss://localhost:6379")
        opts = broker.config.broker_config.connection._options
        assert opts.get("ssl") is True
        assert "connection_class" not in opts

    def test_explicit_ssl_kwarg_preserved(self) -> None:
        broker = self.get_broker(
            ssl=True,
            ssl_ca_certs="/path/to/ca.pem",
        )
        opts = broker.config.broker_config.connection._options
        assert opts.get("ssl") is True
        assert opts.get("ssl_ca_certs") == "/path/to/ca.pem"

    @pytest.mark.asyncio()
    async def test_pubsub_preserves_tls_options(self) -> None:
        broker = self.get_broker(ssl=True, ssl_ca_certs="/path/to/ca.pem")
        broker.subscriber("events")

        with patch("faststream.redis.configs.state.SyncRC") as sync_cluster:
            async with broker:
                await broker.start()

        assert sync_cluster.call_args.kwargs == IsPartialDict({
            "ssl": True,
            "ssl_ca_certs": "/path/to/ca.pem",
        })

    @pytest.mark.parametrize(
        "use_ssl",
        (pytest.param(False, id="plain"), pytest.param(True, id="tls")),
    )
    def test_sasl_plaintext(self, use_ssl: bool) -> None:
        broker = self.get_broker(
            security=SASLPlaintext(username="user", password="pass", use_ssl=use_ssl),
        )
        opts = broker.config.broker_config.connection._options
        assert (opts.get("ssl", False), opts["username"], opts["password"]) == (
            use_ssl,
            "user",
            "pass",
        )
