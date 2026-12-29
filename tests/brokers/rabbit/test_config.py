from unittest.mock import AsyncMock, MagicMock

import pytest

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitRouter
from faststream.rabbit.subscriber.config import RabbitSubscriberConfig


@pytest.mark.rabbit()
def test_ack_first() -> None:
    config = RabbitSubscriberConfig(
        _outer_config=MagicMock(),
        queue=MagicMock(),
        exchange=MagicMock(),
        _ack_policy=AckPolicy.ACK_FIRST,
    )

    assert config.ack_first
    assert config.auto_ack_disabled
    assert config.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.rabbit()
def test_default() -> None:
    broker = RabbitBroker()
    sub = broker.subscriber("test")
    assert sub.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.rabbit()
def test_broker_ack_policy() -> None:
    broker = RabbitBroker(ack_policy=AckPolicy.ACK)
    sub = broker.subscriber("test")
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.rabbit()
def test_router_ack_policy() -> None:
    router = RabbitRouter(ack_policy=AckPolicy.ACK)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.rabbit()
def test_router_overrides_broker() -> None:
    broker = RabbitBroker(ack_policy=AckPolicy.ACK_FIRST)
    router = RabbitRouter(ack_policy=AckPolicy.ACK)
    broker.include_router(router)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.rabbit()
def test_broker_ack_policy_without_router() -> None:
    broker = RabbitBroker(ack_policy=AckPolicy.ACK_FIRST)
    router = RabbitRouter()
    broker.include_router(router)
    sub = router.subscriber("test")
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.rabbit()
def test_sub_overrides_broker() -> None:
    broker = RabbitBroker(ack_policy=AckPolicy.ACK)
    sub = broker.subscriber("test", ack_policy=AckPolicy.ACK_FIRST)
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.rabbit()
def test_sub_overrides_router() -> None:
    router = RabbitRouter(ack_policy=AckPolicy.ACK)
    sub = router.subscriber("test", ack_policy=AckPolicy.ACK_FIRST)
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.rabbit()
def test_sub_overrides_broker_and_router() -> None:
    broker = RabbitBroker(ack_policy=AckPolicy.ACK)
    router = RabbitRouter(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)
    sub = router.subscriber("test", ack_policy=AckPolicy.ACK_FIRST)
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_preregistered_router_subscriber_inherits_broker_ack_policy() -> None:
    router = RabbitRouter()
    sub = router.subscriber("orders")

    @sub
    async def handler() -> None: ...

    initial_policy = sub.ack_policy
    assert initial_policy is AckPolicy.REJECT_ON_ERROR

    broker = RabbitBroker(ack_policy=AckPolicy.ACK_FIRST, logger=None)
    broker.include_router(router)
    broker.config.broker_config.logger._setup(broker.context)

    assert sub.ack_policy is AckPolicy.ACK_FIRST

    queue_mock = MagicMock()
    queue_mock.bind = AsyncMock()
    queue_mock.consume = AsyncMock(return_value="tag-1")
    declarer = MagicMock()
    declarer.declare_queue = AsyncMock(return_value=queue_mock)
    declarer.declare_exchange = AsyncMock(return_value=MagicMock())
    broker.config.broker_config.declarer = declarer

    await sub.start()
    assert queue_mock.consume.call_args.kwargs["no_ack"] is True
