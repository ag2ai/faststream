from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord

from faststream import AckPolicy
from faststream.kafka import KafkaBroker, KafkaRouter, _compat
from faststream.kafka._compat import AIOKAFKA_V013
from faststream.kafka.message import KafkaAckableMessage, KafkaMessage
from faststream.kafka.subscriber.config import KafkaSubscriberConfig


@pytest.mark.kafka()
def test_default() -> None:
    config = KafkaSubscriberConfig()

    assert config.auto_ack_disabled
    assert config.ack_policy is AckPolicy.ACK_FIRST
    assert config.connection_args == {"enable_auto_commit": True}


@pytest.mark.kafka()
def test_ack_first() -> None:
    config = KafkaSubscriberConfig(_ack_policy=AckPolicy.ACK_FIRST)

    assert config.auto_ack_disabled
    assert config.connection_args == {"enable_auto_commit": True}


@pytest.mark.kafka()
def test_custom_ack() -> None:
    config = KafkaSubscriberConfig(_ack_policy=AckPolicy.REJECT_ON_ERROR)

    assert config.ack_policy is AckPolicy.REJECT_ON_ERROR
    assert config.connection_args == {"enable_auto_commit": False}


@pytest.mark.kafka()
def test_broker_ack_policy() -> None:
    broker = KafkaBroker(ack_policy=AckPolicy.REJECT_ON_ERROR)
    sub = broker.subscriber("test")
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.kafka()
def test_router_ack_policy() -> None:
    router = KafkaRouter(ack_policy=AckPolicy.REJECT_ON_ERROR)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.kafka()
@pytest.mark.rabbit()
def test_broker_ack_policy_without_router() -> None:
    broker = KafkaBroker(ack_policy=AckPolicy.REJECT_ON_ERROR)
    router = KafkaRouter()
    broker.include_router(router)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.kafka()
def test_router_overrides_broker() -> None:
    broker = KafkaBroker(ack_policy=AckPolicy.ACK)
    router = KafkaRouter(ack_policy=AckPolicy.REJECT_ON_ERROR)
    broker.include_router(router)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.kafka()
def test_sub_overrides_broker() -> None:
    broker = KafkaBroker(ack_policy=AckPolicy.REJECT_ON_ERROR)
    sub = broker.subscriber("test", ack_policy=AckPolicy.ACK)
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.kafka()
def test_sub_overrides_router() -> None:
    router = KafkaRouter(ack_policy=AckPolicy.REJECT_ON_ERROR)
    sub = router.subscriber("test", ack_policy=AckPolicy.ACK)
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.kafka()
def test_sub_overrides_broker_and_router() -> None:
    broker = KafkaBroker(ack_policy=AckPolicy.REJECT_ON_ERROR)
    router = KafkaRouter(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)
    sub = router.subscriber("test", ack_policy=AckPolicy.ACK)
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.kafka()
def test_preregistered_router_subscriber_inherits_broker_ack_policy() -> None:
    router = KafkaRouter()
    sub = router.subscriber("orders", group_id="workers")
    batch_sub = router.subscriber("orders-batch", group_id="workers", batch=True)

    initial_policy = sub.ack_policy
    assert initial_policy is AckPolicy.ACK_FIRST
    assert sub._connection_args["enable_auto_commit"] is True
    assert sub.parser.msg_class is KafkaMessage

    broker = KafkaBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)

    assert sub.ack_policy is AckPolicy.NACK_ON_ERROR
    assert sub._connection_args["enable_auto_commit"] is False
    assert sub.parser.msg_class is KafkaAckableMessage
    assert batch_sub.ack_policy is AckPolicy.NACK_ON_ERROR
    assert batch_sub._connection_args["enable_auto_commit"] is False
    assert batch_sub.parser.msg_class is KafkaAckableMessage


@pytest.mark.kafka()
def test_preregistered_nested_router_and_reparent() -> None:
    child = KafkaRouter()
    inherited_sub = child.subscriber("orders", group_id="workers")
    explicit_sub = child.subscriber(
        "explicit", group_id="workers", ack_policy=AckPolicy.ACK
    )

    parent = KafkaRouter()
    parent.include_router(child)

    broker = KafkaBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(parent)

    inherited_policy = inherited_sub.ack_policy
    assert inherited_policy is AckPolicy.NACK_ON_ERROR
    assert inherited_sub._connection_args["enable_auto_commit"] is False
    assert explicit_sub.ack_policy is AckPolicy.ACK
    assert explicit_sub._connection_args["enable_auto_commit"] is False

    # Re-parenting to an ACK_FIRST broker restores auto-commit and KafkaMessage.
    other_broker = KafkaBroker(ack_policy=AckPolicy.ACK_FIRST)
    other_broker.include_router(parent)
    assert inherited_sub.ack_policy is AckPolicy.ACK_FIRST
    assert inherited_sub._connection_args["enable_auto_commit"] is True
    assert inherited_sub.parser.msg_class is KafkaMessage


@pytest.mark.kafka()
def test_preregistered_router_overrides_broker_ack_policy() -> None:
    router = KafkaRouter(ack_policy=AckPolicy.ACK)
    sub = router.subscriber("orders", group_id="workers")
    broker = KafkaBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)

    assert sub.ack_policy is AckPolicy.ACK
    assert sub._connection_args["enable_auto_commit"] is False


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_preregistered_router_subscriber_nacks_on_error() -> None:
    router = KafkaRouter()
    sub = router.subscriber("orders", group_id="workers")

    @sub
    async def handler(body: str) -> None:
        msg = "boom"
        raise ValueError(msg)

    broker = KafkaBroker(ack_policy=AckPolicy.NACK_ON_ERROR, logger=None)
    broker.include_router(router)
    broker.config.broker_config.logger._setup(broker.context)

    consumer = MagicMock()
    consumer.commit = AsyncMock()
    consumer.seek = MagicMock()
    sub.parser._setup(consumer)
    sub._build_fastdepends_model()

    record: ConsumerRecord[None, bytes] = ConsumerRecord(
        topic="orders",
        partition=0,
        offset=42,
        timestamp=0,
        timestamp_type=0,
        key=None,
        value=b"hello",
        checksum=None,
        serialized_key_size=-1,
        serialized_value_size=5,
        headers=(),
    )

    with pytest.raises(ValueError, match="boom"):
        await sub.process_message(record)

    consumer.commit.assert_not_called()
    consumer.seek.assert_called_once()


@pytest.mark.kafka()
@pytest.mark.parametrize(
    ("aiokafka_v013", "api_version"),
    (
        pytest.param(False, "2.0", id="aiokafka<0.13"),
        pytest.param(True, None, id="aiokafka>=0.13"),
    ),
)
@pytest.mark.asyncio()
async def test_protocol_version_reaches_aiokafka_before_013(
    monkeypatch: pytest.MonkeyPatch,
    aiokafka_v013: bool,
    api_version: str | None,
) -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3202."""
    driver = AIOKafkaConsumer if aiokafka_v013 == AIOKAFKA_V013 else None
    monkeypatch.setattr(_compat, "AIOKAFKA_V013", aiokafka_v013)
    broker = KafkaBroker(protocol_version="2.0")

    with patch("aiokafka.AIOKafkaConsumer", wraps=driver) as consumer_mock:
        broker.config.broker_config.consumer_builder()

    kwargs = consumer_mock.call_args.kwargs
    if api_version is None:
        assert "api_version" not in kwargs
    else:
        assert kwargs["api_version"] == api_version
