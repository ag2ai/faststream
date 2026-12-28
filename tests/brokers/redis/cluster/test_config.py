from typing import Any

import pytest
from dirty_equals import IsPartialDict
from redis.asyncio.connection import DefaultParser, Encoder

from faststream.redis import RedisClusterBroker
from faststream.redis.broker import RedisClusterBroker as SubpackageRedisClusterBroker
from tests.brokers.redis.base.config import RedisConfigTestcase

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestConfig(RedisClusterTestcaseConfig, RedisConfigTestcase):
    def test_exported_from_broker_subpackage(self) -> None:
        assert SubpackageRedisClusterBroker is RedisClusterBroker

    def test_default_startup_node(self) -> None:
        # get_broker() supplies the test cluster URL instead of the library default.
        broker = RedisClusterBroker()
        options = broker.config.broker_config.connection._options
        assert [(node.host, node.port) for node in options["startup_nodes"]] == [
            ("127.0.0.1", 6379)
        ]

    @pytest.mark.parametrize(
        ("kwargs", "nodes"),
        (
            pytest.param({"url": "redis://seed:6380"}, [("seed", 6380)], id="url"),
            pytest.param(
                {"host": "seed", "port": "7001"}, [("seed", 7001)], id="host-and-port"
            ),
            pytest.param(
                {"url": "redis://wrong:6380", "host": "seed", "port": 7001},
                [("seed", 7001)],
                id="host-and-port-override-url",
            ),
            pytest.param(
                {
                    "url": "redis://first:7001",
                    "startup_nodes": [("second", 7002), ("third", 7003)],
                },
                [("first", 7001), ("second", 7002), ("third", 7003)],
                id="url-and-extra-nodes",
            ),
        ),
    )
    def test_startup_nodes(
        self, kwargs: dict[str, Any], nodes: list[tuple[str, int]]
    ) -> None:
        broker = self.get_broker(**kwargs)
        options = broker.config.broker_config.connection._options
        assert [(node.host, node.port) for node in options["startup_nodes"]] == nodes

    def test_cluster_connection_options(self) -> None:
        broker = self.get_broker(
            url="redis://seed:7001/5",
            db=5,
            client_name="orders",
            health_check_interval=10,
            max_connections=12,
            socket_timeout=5,
            socket_connect_timeout=3,
            socket_read_size=1024,
            socket_keepalive=True,
            retry_on_timeout=True,
            parser_class=DefaultParser,
            encoder_class=Encoder,
            encoding="utf-8",
            encoding_errors="strict",
            graceful_timeout=30.0,
        )
        options = broker.config.broker_config.connection._options
        assert options == IsPartialDict({
            "client_name": "orders",
            "max_connections": 12,
            "health_check_interval": 10,
            "socket_timeout": 5,
            "socket_connect_timeout": 3,
            "socket_keepalive": True,
            "encoding_errors": "strict",
        })
        assert {
            "db",
            "host",
            "port",
            "connection_class",
            "socket_read_size",
            "socket_type",
            "retry_on_timeout",
            "parser_class",
            "encoder_class",
        }.isdisjoint(options)
