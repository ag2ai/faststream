from typing import Any

import pytest
from redis.asyncio.connection import DefaultParser, Encoder

from faststream import AckPolicy
from faststream.redis import RedisClusterBroker, StreamSub
from faststream.redis.broker import RedisClusterBroker as SubpackageRedisClusterBroker
from faststream.redis.parser import BinaryMessageFormatV1

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestConfig(RedisClusterTestcaseConfig):
    def test_broker_ack_policy(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        sub = broker.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
        )
        assert sub.ack_policy is AckPolicy.ACK

    def test_broker_ack_policy_without_router(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        router = self.get_router()
        broker.include_router(router)
        sub = router.subscriber(stream=StreamSub("test", group="g", consumer="c"))
        assert sub.ack_policy is AckPolicy.ACK

    def test_router_overrides_broker(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK_FIRST)
        router = self.get_router(ack_policy=AckPolicy.ACK)
        broker.include_router(router)
        sub = router.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
        )
        assert sub.ack_policy is AckPolicy.ACK

    def test_sub_overrides_broker(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        sub = broker.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
            ack_policy=AckPolicy.ACK_FIRST,
        )
        assert sub.ack_policy is AckPolicy.ACK_FIRST

    def test_sub_overrides_broker_and_router(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        router = self.get_router(ack_policy=AckPolicy.NACK_ON_ERROR)
        broker.include_router(router)
        sub = router.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
            ack_policy=AckPolicy.ACK_FIRST,
        )
        assert sub.ack_policy is AckPolicy.ACK_FIRST

    def test_exported_from_broker_subpackage(self) -> None:
        assert SubpackageRedisClusterBroker is RedisClusterBroker

    @pytest.mark.parametrize(
        ("kwargs", "nodes"),
        (
            ({}, [("127.0.0.1", 6379)]),
            ({"url": "redis://seed:6380"}, [("seed", 6380)]),
            ({"host": "seed", "port": "7001"}, [("seed", 7001)]),
            (
                {"url": "redis://wrong:6380", "host": "seed", "port": 7001},
                [("seed", 7001)],
            ),
            (
                {
                    "url": "redis://first:7001",
                    "startup_nodes": [("second", 7002), ("third", 7003)],
                },
                [("first", 7001), ("second", 7002), ("third", 7003)],
            ),
        ),
    )
    def test_startup_nodes(
        self, kwargs: dict[str, Any], nodes: list[tuple[str, int]]
    ) -> None:
        broker = RedisClusterBroker(**kwargs)
        options = broker.config.broker_config.connection._options
        assert [(node.host, node.port) for node in options["startup_nodes"]] == nodes

    def test_cluster_connection_options(self) -> None:
        broker = RedisClusterBroker(
            "redis://seed:7001/5",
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
        assert options["client_name"] == "orders"
        assert options["max_connections"] == 12
        assert options["health_check_interval"] == 10
        assert options["socket_timeout"] == 5
        assert options["socket_connect_timeout"] == 3
        assert options["socket_keepalive"] is True
        assert options["encoding_errors"] == "strict"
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

    @pytest.mark.parametrize(
        ("url", "kwargs", "expected_url", "expected_protocol"),
        (
            ("redis://seed:7001", {}, "redis://seed:7001", "redis"),
            ("rediss://seed:7001", {}, "rediss://seed:7001", "rediss"),
            (
                "redis://seed:7001",
                {"specification_url": "redis://public:7000", "protocol": "custom"},
                "redis://public:7000",
                "custom",
            ),
        ),
    )
    def test_specification(
        self, url: str, kwargs: dict[str, Any], expected_url: str, expected_protocol: str
    ) -> None:
        broker = RedisClusterBroker(url, **kwargs)
        assert broker.specification.url == [expected_url]
        assert broker.specification.protocol == expected_protocol

    def test_default_message_format(self) -> None:
        assert RedisClusterBroker().message_format is BinaryMessageFormatV1
