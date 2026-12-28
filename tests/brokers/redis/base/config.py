from typing import Any

import pytest

from faststream import AckPolicy
from faststream.redis import StreamSub
from faststream.redis.parser import BinaryMessageFormatV1
from tests.brokers.base.basic import BaseTestcaseConfig


class RedisConfigTestcase(BaseTestcaseConfig[Any]):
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

    @pytest.mark.parametrize(
        "destination",
        (
            pytest.param({"channel": "events"}, id="channel"),
            pytest.param({"list": "jobs"}, id="list"),
            pytest.param({"stream": "events"}, id="stream"),
        ),
    )
    def test_manual_ack_overrides_broker_policy(
        self, destination: dict[str, Any]
    ) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK_FIRST)
        assert broker.subscriber(**destination).ack_policy is AckPolicy.MANUAL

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

    @pytest.mark.parametrize(
        "included",
        (pytest.param(False, id="unbound"), pytest.param(True, id="included")),
    )
    def test_router_ack_policy(self, included: bool) -> None:
        router = self.get_router(ack_policy=AckPolicy.ACK)
        if included:
            self.get_broker().include_router(router)
        sub = router.subscriber(stream=StreamSub("test", group="g", consumer="c"))
        assert sub.ack_policy is AckPolicy.ACK

    @pytest.mark.parametrize(
        "included",
        (pytest.param(False, id="unbound"), pytest.param(True, id="included")),
    )
    def test_sub_overrides_router(self, included: bool) -> None:
        router = self.get_router(ack_policy=AckPolicy.ACK)
        if included:
            self.get_broker().include_router(router)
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
