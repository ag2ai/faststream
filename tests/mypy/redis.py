from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import prometheus_client
from redis.asyncio.client import PubSub as DriverPubSub
from typing_extensions import assert_type

from faststream._internal.basic_types import DecodedMessage
from faststream.redis import (
    ListSub,
    PubSub,
    RedisBroker,
    RedisChannelMessage,
    RedisClusterBroker,
    RedisListMessage,
    RedisMessage as Message,
    RedisPublisher,
    RedisRoute as Route,
    RedisRouter,
    RedisSentinelBroker,
    RedisStreamMessage,
    StreamSub,
    TestRedisBroker,
)
from faststream.redis.call_wrapper import RedisHandlerCallWrapper
from faststream.redis.configs.state import (
    ClusterPubSubProxy,
    ConnectionState,
    RedisClusterConnectionState,
    RedisConnectionState,
    RedisSentinelConnectionState,
)
from faststream.redis.fastapi import (
    RedisRouter as FastAPIRouter,
    RedisSentinelRouter,
)
from faststream.redis.message import RedisMessage as Msg
from faststream.redis.opentelemetry import RedisTelemetryMiddleware
from faststream.redis.prometheus import RedisPrometheusMiddleware
from faststream.redis.publisher.usecase import (
    ChannelPublisher,
    ListBatchPublisher,
    ListPublisher,
    LogicPublisher,
    StreamPublisher,
)
from faststream.redis.subscriber.factory import SubscriberType
from faststream.redis.subscriber.usecases import (
    ChannelSubscriber,
    ListBatchSubscriber,
    ListSubscriber,
    StreamBatchSubscriber,
    StreamSubscriber,
)
from faststream.redis.testing import PEL

PubSubT = TypeVar("PubSubT")


def get_pubsub(state: ConnectionState[Any, PubSubT]) -> PubSubT:
    return state.pubsub()


def check_pubsub_types(
    standalone: RedisConnectionState,
    sentinel: RedisSentinelConnectionState,
    cluster: RedisClusterConnectionState,
) -> None:
    assert_type(get_pubsub(standalone), DriverPubSub)
    assert_type(get_pubsub(sentinel), DriverPubSub)
    assert_type(get_pubsub(cluster), ClusterPubSubProxy)


async def check_multiple_test_brokers() -> None:
    async with TestRedisBroker(RedisBroker()) as br1:
        await br1.publish(None, "test")

    async with TestRedisBroker(
        RedisBroker(),
        RedisBroker(),
    ) as (br1, br2):
        await br1.publish(None, "test")
        await br2.publish(None, "test")

    async with TestRedisBroker(RedisBroker(), pel=PEL()) as br1:
        await br1.publish(None, "test")


def sync_decoder(msg: Message) -> DecodedMessage:
    return ""


async def async_decoder(msg: Message) -> DecodedMessage:
    return ""


async def custom_decoder(
    msg: Message,
    original: Callable[[Message], Awaitable[DecodedMessage]],
) -> DecodedMessage:
    return await original(msg)


RedisClusterBroker(
    ssl=True,
    ssl_ca_certs="ca.pem",
    ssl_certfile="client.pem",
    ssl_keyfile="client.key",
)

RedisBroker(decoder=sync_decoder)
RedisBroker(decoder=async_decoder)
RedisBroker(decoder=custom_decoder)


def sync_parser(msg: Msg) -> Message:
    raise NotImplementedError


async def async_parser(msg: Msg) -> Message:
    raise NotImplementedError


async def custom_parser(
    msg: Msg,
    original: Callable[[Msg], Awaitable[Message]],
) -> Message:
    return await original(msg)


RedisBroker(parser=sync_parser)
RedisBroker(parser=async_parser)
RedisBroker(parser=custom_parser)


def sync_filter(msg: Message) -> bool:
    return True


async def async_filter(msg: Message) -> bool:
    return True


broker = RedisBroker()


sub = broker.subscriber("test")


@sub(
    filter=sync_filter,
)
async def handle() -> None: ...


@sub(
    filter=async_filter,
)
async def handle2() -> None: ...


@broker.subscriber(
    "test",
    parser=sync_parser,
    decoder=sync_decoder,
)
async def handle3() -> None: ...


@broker.subscriber(
    "test",
    parser=async_parser,
    decoder=async_decoder,
)
async def handle4() -> None: ...


@broker.subscriber(
    "test",
    parser=custom_parser,
    decoder=custom_decoder,
)
async def handle5() -> None: ...


@broker.subscriber("test")
@broker.publisher("test2")
def handle6() -> None: ...


@broker.subscriber("test")
@broker.publisher("test2")
async def handle7() -> None: ...


RedisRouter(
    parser=sync_parser,
    decoder=sync_decoder,
)
RedisRouter(
    parser=async_parser,
    decoder=async_decoder,
)
RedisRouter(
    parser=custom_parser,
    decoder=custom_decoder,
)


router = RedisRouter()

router_sub = router.subscriber("test")


@router_sub(
    filter=sync_filter,
)
async def handle8() -> None: ...


@router_sub(
    filter=async_filter,
)
async def handle9() -> None: ...


@router.subscriber(
    "test",
    parser=sync_parser,
    decoder=sync_decoder,
)
async def handle10() -> None: ...


@router.subscriber(
    "test",
    parser=async_parser,
    decoder=async_decoder,
)
async def handle11() -> None: ...


@router.subscriber(
    "test",
    parser=custom_parser,
    decoder=custom_decoder,
)
async def handle12() -> None: ...


@router.subscriber("test")
@router.publisher("test2")
def handle13() -> None: ...


@router.subscriber("test")
@router.publisher("test2")
async def handle14() -> None: ...


def sync_handler() -> None: ...


async def async_handler() -> None: ...


RedisRouter(
    handlers=(
        Route(sync_handler, "test"),
        Route(async_handler, "test"),
        Route(
            sync_handler,
            "test",
            parser=sync_parser,
            decoder=sync_decoder,
        ),
        Route(
            sync_handler,
            "test",
            parser=async_parser,
            decoder=async_decoder,
        ),
        Route(
            sync_handler,
            "test",
            parser=custom_parser,
            decoder=custom_decoder,
        ),
    ),
)


FastAPIRouter(
    parser=sync_parser,
    decoder=sync_decoder,
)
FastAPIRouter(
    parser=async_parser,
    decoder=async_decoder,
)
FastAPIRouter(
    parser=custom_parser,
    decoder=custom_decoder,
)

fastapi_router = FastAPIRouter()
assert_type(fastapi_router.broker, RedisBroker)
sentinel_router = RedisSentinelRouter(
    sentinels=[("localhost", 26379)], sentinel_master_name="mymaster"
)
assert_type(sentinel_router.broker, RedisSentinelBroker)

fastapi_sub = fastapi_router.subscriber("test")


@fastapi_sub(
    filter=sync_filter,
)
async def handle15() -> None: ...


@fastapi_sub(
    filter=async_filter,
)
async def handle16() -> None: ...


@fastapi_router.subscriber(
    "test",
    parser=sync_parser,
    decoder=sync_decoder,
)
async def handle17() -> None: ...


@fastapi_router.subscriber(
    "test",
    parser=async_parser,
    decoder=async_decoder,
)
async def handle18() -> None: ...


@fastapi_router.subscriber(
    "test",
    parser=custom_parser,
    decoder=custom_decoder,
)
async def handle19() -> None: ...


@fastapi_router.subscriber("test")
@fastapi_router.publisher("test2")
def handle20() -> None: ...


@fastapi_router.subscriber("test")
@fastapi_router.publisher("test2")
async def handle21() -> None: ...


otlp_middleware = RedisTelemetryMiddleware()
RedisBroker().add_middleware(otlp_middleware)
RedisBroker(middlewares=[otlp_middleware])


prometheus_middleware = RedisPrometheusMiddleware(registry=prometheus_client.REGISTRY)
RedisBroker().add_middleware(prometheus_middleware)
RedisBroker(middlewares=[prometheus_middleware])


async def check_broker_publish_result_type(optional_stream: str | None = "test") -> None:
    broker = RedisBroker()

    publish_with_confirm = await broker.publish(None)
    assert_type(publish_with_confirm, int)

    publish_without_confirm = await broker.publish(None, stream="test")
    assert_type(publish_without_confirm, bytes)

    publish_confirm_bool = await broker.publish(None, stream=optional_stream)
    assert_type(publish_confirm_bool, int | bytes)

    publish_with_confirm = await broker.publish_batch(None, list="test")
    assert_type(publish_with_confirm, int)


def fake_bool() -> bool:
    return True


async def check_publisher_publish_result_types(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    p = broker.publisher(channel="test")
    assert_type(p, ChannelPublisher)
    assert_type(await p.publish(None), int)

    p1 = broker.publisher(list="test")
    assert_type(p1, ListPublisher)
    assert_type(await p1.publish(None), int)

    p2 = broker.publisher(list=ListSub("test", batch=True))
    assert_type(p2, ListBatchPublisher)
    assert_type(await p2.publish(None), int)

    p2_plain = broker.publisher(list=ListSub("test"))
    assert_type(p2_plain, ListPublisher)

    p2_unknown = broker.publisher(list=ListSub("test", batch=fake_bool()))
    assert_type(p2_unknown, ListBatchPublisher | ListPublisher)

    p3 = broker.publisher(stream="stream")
    assert_type(p3, StreamPublisher)
    assert_type(await p3.publish(None), bytes)


async def check_request_response_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    broker = RedisBroker()

    broker_response = await broker.request(None, "test")
    assert_type(broker_response, RedisChannelMessage)

    p = broker.publisher("test")
    publisher_response = await p.request(None)
    assert_type(publisher_response, RedisChannelMessage)

    p1 = broker.publisher(list="test")
    publisher_response = await p1.request(None)
    assert_type(publisher_response, RedisChannelMessage)

    p2 = broker.publisher(list=ListSub("test", batch=True))
    publisher_response = await p2.request(None)
    assert_type(publisher_response, RedisChannelMessage)

    p3 = broker.publisher(stream="stream")
    publisher_response = await p3.request(None)
    assert_type(publisher_response, RedisChannelMessage)


async def check_channel_subscriber_message_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    subscriber = broker.subscriber("test")

    message = await subscriber.get_one()
    assert_type(message, RedisChannelMessage | None)

    async for msg in subscriber:
        assert_type(msg, RedisChannelMessage)


async def check_stream_subscriber_message_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    subscriber = broker.subscriber(stream=StreamSub("test"))

    message = await subscriber.get_one()
    assert_type(message, RedisStreamMessage | None)
    if message is not None:
        assert_type(await message.get_delivery_count(), int)

    async for msg in subscriber:
        assert_type(msg, RedisStreamMessage)


async def check_list_subscriber_message_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    subscriber = broker.subscriber(list=ListSub("test"))

    message = await subscriber.get_one()
    assert_type(message, RedisListMessage | None)

    async for msg in subscriber:
        assert_type(msg, RedisListMessage)


def check_channel_subscriber_instance_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    sub1 = broker.subscriber("test")
    assert_type(sub1, ChannelSubscriber)

    sub2 = broker.subscriber(channel="test", max_workers=2)
    assert_type(sub2, ChannelSubscriber)


def check_stream_subscriber_instance_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    sub1 = broker.subscriber(stream="test")
    assert_type(sub1, StreamSubscriber)

    sub2 = broker.subscriber(stream=StreamSub("test"))
    assert_type(sub2, StreamSubscriber)

    sub2_batch = broker.subscriber(stream=StreamSub("test", batch=True))
    assert_type(sub2_batch, StreamBatchSubscriber)

    sub2_unknown = broker.subscriber(stream=StreamSub("test", batch=fake_bool()))
    assert_type(sub2_unknown, StreamSubscriber | StreamBatchSubscriber)

    sub3 = broker.subscriber(stream="test", max_workers=2)
    assert_type(sub3, StreamSubscriber)


def check_list_subscriber_instance_type(
    broker: RedisBroker | RedisRouter | FastAPIRouter,
) -> None:
    sub1 = broker.subscriber(list="test")
    assert_type(sub1, ListSubscriber)

    sub2 = broker.subscriber(list=ListSub("test"))
    assert_type(sub2, ListSubscriber)

    assert_type(RedisBroker().subscriber(list="test", persistent=False), ListSubscriber)

    sub2_batch = broker.subscriber(list=ListSub("test", batch=True))
    assert_type(sub2_batch, ListBatchSubscriber)

    sub2_unknown = broker.subscriber(list=ListSub("test", batch=fake_bool()))
    assert_type(sub2_unknown, ListSubscriber | ListBatchSubscriber)

    sub3 = broker.subscriber(list="test", max_workers=2)
    assert_type(sub3, ListSubscriber)


def check_destination_is_required(broker: RedisBroker, router: FastAPIRouter) -> None:
    # without a channel, list or stream both raise `SetupError`
    broker.subscriber()  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
    broker.publisher()  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
    router.subscriber()  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
    router.publisher()  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]


def check_runtime_destination_type(broker: RedisBroker, name: str | None) -> None:
    assert_type(broker.subscriber(list=name), SubscriberType)
    assert_type(broker.subscriber(stream=name), SubscriberType)

    assert_type(broker.publisher(list=name), LogicPublisher)
    assert_type(broker.publisher(stream=name), LogicPublisher)


async def check_call_assertions_take_the_redis_fields(
    broker: RedisBroker | FastAPIRouter | RedisRouter,
) -> None:
    subscriber = broker.subscriber("test")

    @subscriber()
    def decorated(value: int, /) -> str:
        return str(value)

    assert_type(decorated, RedisHandlerCallWrapper[[int], str])

    # A sync handler: mypy and pyright spell an `async def`'s return type differently
    @broker.subscriber("test")
    def handle() -> None: ...

    assert_type(handle, RedisHandlerCallWrapper[[], None])
    await handle.assert_called_once_with(None, channel="test")
    await handle.assert_called_with(channel="test")
    await handle.assert_any_call(channel="test")

    # Every subscriber kind builds the one wrapper; which name answers is a runtime check
    @broker.subscriber(list="test")
    def from_list() -> None: ...

    assert_type(from_list, RedisHandlerCallWrapper[[], None])
    await from_list.assert_called_once_with(None, list="test")

    @broker.subscriber(stream="test")
    def from_stream() -> None: ...

    assert_type(from_stream, RedisHandlerCallWrapper[[], None])
    await from_stream.assert_called_once_with(None, stream="test")

    # The publisher's own type is pinned in `check_publisher_publish_result_types`; here
    # its methods take the three fields, which only the Redis mixin gives them
    publisher = broker.publisher("test")

    @publisher
    def published() -> None: ...

    assert_type(published, RedisHandlerCallWrapper[[], None])
    await publisher.assert_called_once_with(None, channel="test")
    await publisher.assert_called_with(list="test")
    await publisher.assert_any_call(stream="test")


RedisBroker(routers=[RedisRouter()])
RedisBroker().include_router(RedisRouter())
RedisBroker().include_routers(RedisRouter())

RedisRouter(routers=[RedisRouter()])
RedisRouter().include_router(RedisRouter())
RedisRouter().include_routers(RedisRouter())

FastAPIRouter().include_router(RedisRouter())


# `RedisPublisher` is documented as a copy of `RedisRegistrator.publisher(...)`
# arguments, so it must accept the same schema objects that method does.
RedisRouter(
    handlers=(
        Route(
            async_handler,
            channel=PubSub("test"),
            publishers=(
                RedisPublisher(channel=PubSub("test")),
                RedisPublisher(list=ListSub("test")),
                RedisPublisher(stream=StreamSub("test")),
            ),
        ),
    ),
)


@RedisBroker().subscriber(stream=StreamSub("test", batch=True))
async def handle_stream_batch() -> None: ...


@RedisBroker().subscriber(list=ListSub("test", batch=True))
async def handle_list_batch() -> None: ...


def accepts_any_list_sub(list_sub: ListSub) -> None: ...


accepts_any_list_sub(ListSub("test", batch=True))


def accepts_list_publisher(publisher: ListPublisher) -> None: ...


# `publish(*messages)` of a batch publisher would take the `list` passed
# positionally to `ListPublisher.publish` as a second message
batch_publisher = RedisBroker().publisher(list=ListSub("test", batch=True))
accepts_list_publisher(batch_publisher)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
