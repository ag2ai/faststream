import asyncio
from uuid import uuid4

import pytest
import zmq.asyncio

from faststream import FastStream
from faststream.exceptions import SetupError
from faststream.specification import AsyncAPI
from faststream.zmq import (
    PubSubRouter,
    ReqRepRouter,
    TestZMQBroker,
    ZMQBroker,
    ZMQPattern,
    ZMQRoute,
)
from tests.brokers.zmq.test_pubsub import publish_until
from tests.brokers.zmq.test_transport import endpoint_for

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_mixed_patterns_and_topic_filters(with_real: bool) -> None:
    broker = ZMQBroker()
    incoming, outgoing = f"inproc://{uuid4()}", f"inproc://{uuid4()}"
    router = PubSubRouter(outgoing, prefix="app_")
    seen: set[str] = set()
    done = asyncio.Event()

    @broker.router(incoming).subscriber()
    @router.publisher("events.created", bind=True)
    async def handle(name: str, user_id: int) -> str:
        assert (name, user_id) == ("John", 1)
        return "Hi!"

    @router.subscriber("events.", bind=False)
    async def broad(message: str) -> None:
        assert message == "Hi!"
        seen.add("broad")
        if seen == {"broad", "exact"}:
            done.set()

    @router.subscriber("events.created")
    async def exact(message: str) -> None:
        assert message == "Hi!"
        seen.add("exact")
        if seen == {"broad", "exact"}:
            done.set()

    @router.subscriber("other.")
    async def ignored(message: str) -> None:
        pytest.fail(message)

    broker.include_router(router)
    async with TestZMQBroker(broker, with_real=with_real) as client:
        await publish_until(
            lambda: client.publish({"name": "John", "user_id": 1}, incoming), done
        )
        if with_real:
            connection = await client.connect()
            assert connection.route(incoming).pattern is ZMQPattern.PUSH_PULL
            assert {
                r.pattern for r in connection.routes.values() if r.endpoint == outgoing
            } == {ZMQPattern.PUB_SUB}


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_client_pubsub_with_separate_endpoint_and_topic(with_real: bool) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, "tcp")
    receiver = ZMQBroker(zmq_context=context)
    sender = ZMQBroker()
    done = asyncio.Event()

    @receiver.router(endpoint, pattern=ZMQPattern.PUB_SUB).subscriber(
        "events.", bind=False
    )
    async def handle(message: str) -> None:
        assert message == "hello"
        done.set()

    try:
        async with TestZMQBroker(receiver, sender, with_real=with_real) as (_, client):
            await publish_until(
                lambda: client.publish(
                    "hello", endpoint, topic="events.created", bind=True
                ),
                done,
            )
    finally:
        context.term()


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_rpc_pattern_on_decorator_and_client(with_real: bool) -> None:
    endpoint = f"inproc://{uuid4()}"
    broker = ZMQBroker()

    router = broker.router(endpoint, pattern=ZMQPattern.REQ_REP)

    @router.subscriber(bind=True)
    async def handle(message: str) -> str:
        return message + "!"

    publisher = router.publisher(bind=False)
    async with TestZMQBroker(broker, with_real=with_real) as client:
        reply = await publisher.request("hello")
        assert await reply.decode() == "hello!"
        response = await client.request("hello", endpoint)
        assert await response.decode() == "hello!"


@pytest.mark.parametrize("version", ("2.6.0", "3.0.0"))
async def test_schema_and_delayed_routes_with_endpoint_options(version: str) -> None:
    async def handle(message: str) -> str:
        return message

    incoming, outgoing = "inproc://requests", "inproc://events"
    events = PubSubRouter(outgoing)
    requests = ReqRepRouter(
        incoming,
        handlers=[
            ZMQRoute(handle, publishers=[events.publisher("events.created", bind=True)])
        ],
    )
    broker = ZMQBroker(routers=[requests, events])
    events.subscriber("events.", bind=False)(handle)
    schema = FastStream(
        broker, specification=AsyncAPI(schema_version=version)
    ).schema.to_specification()
    assert schema.to_jsonable()["channels"]
    assert {route.pattern for route in broker.config.routes.values()} == {
        ZMQPattern.REQ_REP,
        ZMQPattern.PUB_SUB,
    }


@pytest.mark.parametrize("option", ("pattern", "bind"))
async def test_conflicting_endpoint_options(option: str) -> None:
    broker = ZMQBroker()
    endpoint = "inproc://conflict"
    router = broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
    router.subscriber("a", bind=False)
    if option == "pattern":
        broker.router(endpoint, pattern=ZMQPattern.REQ_REP).subscriber()
    else:
        router.subscriber("b", bind=True)
    with pytest.raises(SetupError, match="Conflicting ZeroMQ"):
        _ = broker.specification


@pytest.mark.parametrize(
    "with_real", (False, pytest.param(True, marks=pytest.mark.connected))
)
async def test_same_topic_at_different_endpoints(with_real: bool) -> None:
    broker = ZMQBroker()
    first, second = f"inproc://{uuid4()}", f"inproc://{uuid4()}"
    seen: dict[str, str] = {}
    done = asyncio.Event()

    @broker.router(first, pattern=ZMQPattern.PUB_SUB).subscriber("events", bind=False)
    async def first_handler(message: str) -> None:
        seen["first"] = message
        if len(seen) == 2:
            done.set()

    @broker.router(second, pattern=ZMQPattern.PUB_SUB).subscriber("events", bind=False)
    async def second_handler(message: str) -> None:
        seen["second"] = message
        if len(seen) == 2:
            done.set()

    first_publisher = broker.router(first, pattern=ZMQPattern.PUB_SUB).publisher(
        "events", bind=True
    )
    second_publisher = broker.router(second, pattern=ZMQPattern.PUB_SUB).publisher(
        "events", bind=True
    )
    async with TestZMQBroker(broker, with_real=with_real):

        async def send() -> None:
            await first_publisher.publish("one")
            await second_publisher.publish("two")

        await publish_until(send, done)
    assert seen == {"first": "one", "second": "two"}


@pytest.mark.connected()
async def test_publisher_bind_can_be_set_after_subscriber_started() -> None:
    broker = ZMQBroker()
    endpoint = f"inproc://{uuid4()}"
    done = asyncio.Event()

    @broker.router(endpoint, pattern=ZMQPattern.PUB_SUB).subscriber("events.", bind=False)
    async def handle(message: str) -> None:
        assert message == "hello"
        done.set()

    try:
        await broker.start()
        await publish_until(
            lambda: broker.publish("hello", endpoint, topic="events.created", bind=True),
            done,
        )
    finally:
        await broker.stop()
