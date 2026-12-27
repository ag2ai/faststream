from typing import Any

import pytest
from dirty_equals import IsPartialDict
from redis.asyncio.connection import DefaultParser, Encoder

from faststream import AckPolicy
from faststream.redis import RedisClusterBroker, StreamSub
from faststream.redis.broker import RedisClusterBroker as SubpackageRedisClusterBroker
from faststream.redis.parser import BinaryMessageFormatV1

from .basic import RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestConfig(RedisClusterTestcaseConfig):
    @pytest.mark.parametrize(
        ("destination", "expected"),
        (
            pytest.param({"channel": "events"}, AckPolicy.MANUAL, id="channel"),
            pytest.param({"list": "jobs"}, AckPolicy.MANUAL, id="list"),
            pytest.param({"stream": "events"}, AckPolicy.MANUAL, id="stream"),
            pytest.param(
                {"stream": StreamSub("events", group="g", consumer="c")},
                AckPolicy.REJECT_ON_ERROR,
                id="group",
            ),
            pytest.param(
                {"stream": StreamSub("events", group="g", consumer="c", no_ack=True)},
                AckPolicy.MANUAL,
                id="no-ack",
            ),
            pytest.param(
                {
                    "stream": StreamSub(
                        "events", group="g", consumer="c", min_idle_time=1000
                    )
                },
                AckPolicy.REJECT_ON_ERROR,
                id="autoclaim",
            ),
        ),
    )
    def test_default_ack_policy(
        self, destination: dict[str, Any], expected: AckPolicy
    ) -> None:
        broker = self.get_broker()
        assert broker.subscriber(**destination).ack_policy is expected

    def test_broker_ack_policy(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        sub = broker.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
        )
        assert sub.ack_policy is AckPolicy.ACK

    def test_router_inherits_broker_ack_policy(self) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        router = self.get_router()
        broker.include_router(router)
        sub = router.subscriber(stream=StreamSub("test", group="g", consumer="c"))
        assert sub.ack_policy is AckPolicy.ACK

    def test_router_ack_policy(self) -> None:
        broker = self.get_broker()
        router = self.get_router(ack_policy=AckPolicy.ACK)
        broker.include_router(router)
        sub = router.subscriber(stream=StreamSub("test", group="g", consumer="c"))
        assert sub.ack_policy is AckPolicy.ACK

    def test_sub_overrides_router(self) -> None:
        broker = self.get_broker()
        router = self.get_router(ack_policy=AckPolicy.ACK)
        broker.include_router(router)
        sub = router.subscriber(
            stream=StreamSub("test", group="g", consumer="c"),
            ack_policy=AckPolicy.ACK_FIRST,
        )
        assert sub.ack_policy is AckPolicy.ACK_FIRST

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

    @pytest.mark.parametrize(
        ("url", "kwargs", "expected_url", "expected_protocol"),
        (
            pytest.param(
                "redis://seed:7001", {}, "redis://seed:7001", "redis", id="plain"
            ),
            pytest.param(
                "rediss://seed:7001", {}, "rediss://seed:7001", "rediss", id="tls"
            ),
            pytest.param(
                "redis://seed:7001",
                {"specification_url": "redis://public:7000", "protocol": "custom"},
                "redis://public:7000",
                "custom",
                id="explicit-specification",
            ),
        ),
    )
    def test_specification(
        self, url: str, kwargs: dict[str, Any], expected_url: str, expected_protocol: str
    ) -> None:
        broker = self.get_broker(url=url, **kwargs)
        assert (broker.specification.url, broker.specification.protocol) == (
            [expected_url],
            expected_protocol,
        )

    def test_default_message_format(self) -> None:
        assert self.get_broker().message_format is BinaryMessageFormatV1
