from typing import Any
from unittest.mock import MagicMock

import pytest
from redis.asyncio import BlockingConnectionPool

from faststream import AckPolicy
from faststream._internal.constants import EMPTY
from faststream.redis import ListSub, PubSub, RedisBroker, RedisRouter, StreamSub
from faststream.redis.configs import RedisConnectionState
from faststream.redis.subscriber.config import RedisSubscriberConfig


@pytest.mark.redis()
def test_channel_sub() -> None:
    config = RedisSubscriberConfig[Any, Any](
        _outer_config=MagicMock(),
        channel_sub=PubSub("test_channel"),
    )
    assert config.ack_policy is AckPolicy.MANUAL


@pytest.mark.redis()
def test_list_sub() -> None:
    config = RedisSubscriberConfig[Any, Any](
        _outer_config=MagicMock(),
        list_sub=ListSub("test_list"),
    )
    assert config.ack_policy is AckPolicy.MANUAL


@pytest.mark.redis()
def test_stream_sub() -> None:
    config = RedisSubscriberConfig[Any, Any](
        _outer_config=MagicMock(),
        stream_sub=StreamSub("test_stream"),
    )
    assert config.ack_policy is AckPolicy.MANUAL


@pytest.mark.redis()
def test_stream_with_group() -> None:
    config = RedisSubscriberConfig[Any, Any](
        _outer_config=MagicMock(ack_policy=EMPTY),
        stream_sub=StreamSub(
            "test_stream",
            group="test_group",
            consumer="test_consumer",
        ),
    )
    assert config.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.redis()
@pytest.mark.redis_cluster()
def test_stream_sub_with_no_ack_group() -> None:
    with pytest.warns(
        RuntimeWarning,
        match="`no_ack` is not supported by consumer group with last_id other than `>`",
    ):
        config = RedisSubscriberConfig[Any, Any](
            _outer_config=MagicMock(),
            stream_sub=StreamSub(
                "test_stream",
                group="test_group",
                consumer="test_consumer",
                no_ack=True,
                last_id="$",
            ),
        )
    assert config.ack_policy is AckPolicy.MANUAL


@pytest.mark.redis()
def test_stream_with_group_and_min_idle_time() -> None:
    config = RedisSubscriberConfig[Any, Any](
        _outer_config=MagicMock(ack_policy=EMPTY),
        stream_sub=StreamSub(
            "test_stream",
            group="test_group",
            consumer="test_consumer",
            min_idle_time=1000,
        ),
    )
    assert config.ack_policy is AckPolicy.REJECT_ON_ERROR


@pytest.mark.redis()
@pytest.mark.redis_cluster()
def test_stream_declare_without_group_warning() -> None:
    with pytest.warns(
        RuntimeWarning,
        match="`declare` has no effect without consumer group",
    ):
        StreamSub("test_stream", declare=False)


@pytest.mark.redis()
def test_broker_ack_policy() -> None:
    broker = RedisBroker(ack_policy=AckPolicy.ACK)
    sub = broker.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
    )
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.redis()
def test_router_ack_policy() -> None:
    router = RedisRouter(ack_policy=AckPolicy.ACK)
    sub = router.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
    )
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.redis()
@pytest.mark.rabbit()
def test_broker_ack_policy_without_router() -> None:
    broker = RedisBroker(ack_policy=AckPolicy.ACK)
    router = RedisRouter()
    broker.include_router(router)
    sub = router.subscriber(stream=StreamSub("test", group="g", consumer="c"))
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.redis()
def test_router_overrides_broker() -> None:
    broker = RedisBroker(ack_policy=AckPolicy.ACK_FIRST)
    router = RedisRouter(ack_policy=AckPolicy.ACK)
    broker.include_router(router)
    sub = router.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
    )
    assert sub.ack_policy is AckPolicy.ACK


@pytest.mark.redis()
def test_sub_overrides_broker() -> None:
    broker = RedisBroker(ack_policy=AckPolicy.ACK)
    sub = broker.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
        ack_policy=AckPolicy.ACK_FIRST,
    )
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.redis()
def test_sub_overrides_router() -> None:
    router = RedisRouter(ack_policy=AckPolicy.ACK)
    sub = router.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
        ack_policy=AckPolicy.ACK_FIRST,
    )
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.redis()
def test_sub_overrides_broker_and_router() -> None:
    broker = RedisBroker(ack_policy=AckPolicy.ACK)
    router = RedisRouter(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)
    sub = router.subscriber(
        stream=StreamSub("test", group="g", consumer="c"),
        ack_policy=AckPolicy.ACK_FIRST,
    )
    assert sub.ack_policy is AckPolicy.ACK_FIRST


@pytest.mark.redis()
def test_preregistered_router_subscriber_inherits_broker_ack_policy() -> None:
    router = RedisRouter()
    stream_sub = router.subscriber(stream=StreamSub("orders", group="g", consumer="c"))
    channel_sub = router.subscriber("updates")

    initial_policy = stream_sub.ack_policy
    assert initial_policy is AckPolicy.REJECT_ON_ERROR
    assert channel_sub.ack_policy is AckPolicy.MANUAL

    broker = RedisBroker(ack_policy=AckPolicy.NACK_ON_ERROR)
    broker.include_router(router)

    assert stream_sub.ack_policy is AckPolicy.NACK_ON_ERROR
    assert channel_sub.ack_policy is AckPolicy.MANUAL


@pytest.mark.redis()
@pytest.mark.asyncio()
async def test_connection_pool_class() -> None:
    broker = RedisBroker(max_connections=2, connection_pool_class=BlockingConnectionPool)
    connection = broker.config.broker_config.connection
    assert isinstance(connection, RedisConnectionState)

    client = await connection.connect()
    try:
        pool = client.connection_pool
        assert isinstance(pool, BlockingConnectionPool)
        assert pool.max_connections == 2
    finally:
        await connection.disconnect()
