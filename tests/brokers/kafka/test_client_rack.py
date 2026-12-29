import pytest

from faststream.exceptions import SetupError
from faststream.kafka import KafkaBroker, KafkaRoute
from faststream.kafka.configs.broker import KafkaBrokerConfig
from faststream.kafka.fastapi import KafkaRouter as FastAPIKafkaRouter
from tests.marks import require_aiokafka_v014


@pytest.mark.kafka()
class TestBrokerClientRack:
    def test_broker_config_stores_client_rack(self) -> None:
        config = KafkaBrokerConfig(client_rack="us-east-1a")

        assert config.client_rack == "us-east-1a"

    def test_broker_config_client_rack_defaults_to_none(self) -> None:
        assert KafkaBrokerConfig().client_rack is None

    @require_aiokafka_v014
    @pytest.mark.asyncio()
    async def test_broker_forwards_client_rack_to_consumer(self) -> None:
        broker = KafkaBroker(client_rack="us-east-1a")
        consumer = broker.config.broker_config.consumer_builder()

        assert broker.config.broker_config.client_rack == "us-east-1a"
        assert consumer._client_rack == "us-east-1a"

    @pytest.mark.asyncio()
    @require_aiokafka_v014
    async def test_broker_omits_client_rack_when_not_set(self) -> None:
        broker = KafkaBroker()
        consumer = broker.config.broker_config.consumer_builder()

        assert consumer._client_rack is None

    def test_broker_client_rack_requires_aiokafka_014(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3202."""
        monkeypatch.setattr("faststream.kafka._compat.AIOKAFKA_V014", False)

        with pytest.raises(SetupError, match=r"aiokafka 0\.14\.0"):
            KafkaBroker(client_rack="us-east-1a")


@pytest.mark.kafka()
class TestSubscriberClientRack:
    @require_aiokafka_v014
    def test_subscriber_passes_client_rack(self) -> None:
        broker = KafkaBroker()

        sub = broker.subscriber(
            "test-topic",
            group_id="test-group",
            client_rack="sub-rack",
        )

        assert sub._connection_args["client_rack"] == "sub-rack"

    def test_subscriber_omits_client_rack_when_not_set(self) -> None:
        broker = KafkaBroker()

        sub = broker.subscriber("test-topic", group_id="test-group")

        # An unset subscriber value means "no override": client_rack must be
        # absent so the broker-level default is used instead.
        assert "client_rack" not in sub._connection_args

    def test_subscriber_client_rack_requires_aiokafka_014(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3202."""
        monkeypatch.setattr("faststream.kafka._compat.AIOKAFKA_V014", False)
        broker = KafkaBroker()

        with pytest.raises(SetupError, match=r"aiokafka 0\.14\.0"):
            broker.subscriber(
                "test-topic",
                group_id="test-group",
                client_rack="sub-rack",
            )

    @require_aiokafka_v014
    @pytest.mark.asyncio()
    async def test_subscriber_client_rack_overrides_broker_default(self) -> None:
        broker = KafkaBroker(client_rack="broker-rack")
        sub = broker.subscriber(
            "test-topic",
            group_id="test-group",
            client_rack="sub-rack",
        )

        consumer = sub.consumer_builder(**sub._connection_args)
        default_consumer = broker.config.broker_config.consumer_builder()
        assert (
            consumer._client_rack,
            default_consumer._client_rack,
        ) == (
            "sub-rack",
            "broker-rack",
        )

    def test_route_accepts_client_rack(self) -> None:
        async def handler(msg: str) -> None: ...

        route = KafkaRoute(
            handler,
            "test-topic",
            group_id="test-group",
            client_rack="route-rack",
        )

        assert route.kwargs["client_rack"] == "route-rack"

    @require_aiokafka_v014
    def test_fastapi_router_passes_client_rack(self) -> None:
        router = FastAPIKafkaRouter()
        sub = router.subscriber(
            "test-topic",
            group_id="test-group",
            client_rack="fastapi-rack",
        )

        assert sub._connection_args["client_rack"] == "fastapi-rack"
