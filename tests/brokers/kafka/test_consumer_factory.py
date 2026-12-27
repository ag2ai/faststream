from unittest.mock import patch

import pytest

from faststream.exceptions import IncorrectState, SetupError
from tests.brokers.kafka.basic import KafkaMemoryTestcaseConfig


@pytest.mark.kafka()
class TestConsumerFactory(KafkaMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        ("v013", "v014", "expected"),
        (
            pytest.param(False, False, {"api_version": "2.0"}, id="aiokafka<0.13"),
            pytest.param(True, False, {}, id="aiokafka==0.13"),
            pytest.param(True, True, {"client_rack": "rack"}, id="aiokafka>=0.14"),
        ),
    )
    def test_versioned_options_from_config_and_call(
        self,
        monkeypatch: pytest.MonkeyPatch,
        v013: bool,
        v014: bool,
        expected: dict[str, str],
    ) -> None:
        monkeypatch.setattr("faststream.kafka._compat.AIOKAFKA_V013", v013)
        monkeypatch.setattr("faststream.kafka._compat.AIOKAFKA_V014", v014)

        client_rack = "rack" if v014 else None
        configured = self.get_broker(
            bootstrap_servers="kafka",
            protocol_version="2.0",
            client_rack=client_rack,
        )
        broker = self.get_broker(bootstrap_servers="kafka")

        with patch("aiokafka.AIOKafkaConsumer") as consumer:
            configured.config.broker_config.consumer_builder()
            broker.config.broker_config.consumer_builder(
                api_version="2.0",
                client_rack=client_rack,
            )

        keys = ("bootstrap_servers", "api_version", "client_rack")
        expected_options = {"bootstrap_servers": ["kafka"], **expected}
        assert [
            {key: call.kwargs[key] for key in keys if key in call.kwargs}
            for call in consumer.call_args_list
        ] == [expected_options, expected_options]

    def test_unsupported_rack_override_fails_before_driver_call(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("faststream.kafka._compat.AIOKAFKA_V014", False)

        broker = self.get_broker()

        with pytest.raises(SetupError, match=r"aiokafka 0\.14\.0"):
            broker.config.broker_config.consumer_builder(client_rack="rack")

    def test_unattached_router_requires_a_broker(self) -> None:
        sub = self.get_router().subscriber("topic")

        with pytest.raises(IncorrectState):
            sub.consumer_builder()

    def test_subscriber_overrides_are_local_to_each_consumer(self) -> None:
        router = self.get_router()

        sub = router.subscriber("topic")

        with patch("aiokafka.AIOKafkaConsumer") as consumer:
            broker = self.get_broker(client_id="broker")
            broker.include_router(router)

            sub.consumer_builder("topic", client_id="subscriber")
            sub.consumer_builder()

        first, second = consumer.call_args_list
        assert (first.args, first.kwargs["client_id"], second.kwargs["client_id"]) == (
            ("topic",),
            "subscriber",
            "broker",
        )

    @pytest.mark.asyncio()
    async def test_connect_after_test_broker_uses_real_consumer_settings(self) -> None:
        broker = self.get_broker(
            bootstrap_servers="kafka:9092", consumer_only=True, acks="all"
        )

        with patch("aiokafka.AIOKafkaConsumer") as consumer:
            async with self.patch_broker(broker):
                broker.config.broker_config.consumer_builder()

            async with broker:
                consumer_builder = await broker.connect()
                consumer_builder(group_id="group")

        consumer.assert_called_once()
        options = consumer.call_args.kwargs
        assert options["bootstrap_servers"] == ["kafka:9092"]
        assert options["group_id"] == "group"
        assert "acks" not in options
