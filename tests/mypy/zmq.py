from typing_extensions import assert_type

from faststream.zmq import (
    PubSubRouter,
    PushPullRouter,
    ReqRepRouter,
    TestZMQBroker,
    ZMQBroker,
)
from faststream.zmq.config import ZMQPattern
from faststream.zmq.message import ZMQMessage
from faststream.zmq.runtime import ZMQConnection

broker = ZMQBroker(
    endpoint_aliases={"test": "inproc://test", "response": "inproc://response"}
)
router = broker.router("test")
assert_type(router, PushPullRouter)


@router.subscriber()
@broker.router("response").publisher()
async def handle(name: str, user_id: int) -> str:
    return f"{name}: {user_id}"


async def check_api() -> None:
    async with TestZMQBroker(broker) as client:
        assert_type(client, ZMQBroker)
        await client.publish({"name": "John", "user_id": 1}, "test")
    async with TestZMQBroker(broker, ZMQBroker(endpoint_aliases={})) as (first, second):
        assert_type(first, ZMQBroker)
        assert_type(second, ZMQBroker)
    assert_type(await broker.connect(), ZMQConnection)
    assert_type(await broker.subscriber("test").get_one(), ZMQMessage | None)
    assert_type(await broker.request("test", "test"), ZMQMessage)


async def check_endpoint_api() -> None:
    direct = ZMQBroker()
    direct.publisher("inproc://output")
    direct.subscriber("tcp://127.0.0.1:5555")
    async with TestZMQBroker(direct) as client:
        await client.publish("hello", "inproc://output")
    async with ZMQBroker() as client:
        assert_type(await client.request("hello", "tcp://127.0.0.1:5555"), ZMQMessage)


@PubSubRouter("tcp://127.0.0.1:5557").subscriber("events.")
@PubSubRouter("inproc://notifications").publisher("notifications.created")
async def filtered(message: str) -> str:
    return message


async def check_filtered_client() -> None:
    async with ZMQBroker() as client:
        await client.publish(
            "hello", "tcp://127.0.0.1:5557", topic="events.created", bind=True
        )


jobs = PushPullRouter("inproc://jobs")
events = PubSubRouter("inproc://events")
rpc = ReqRepRouter("inproc://rpc")
broker.include_routers(jobs, events, rpc)


@jobs.subscriber()
@events.publisher("orders.created")
async def dispatch(message: str) -> str:
    return message


@events.subscriber("orders.")
async def event(message: str) -> None:
    pass


@rpc.subscriber()
async def echo(message: str) -> str:
    return message


assert_type(
    broker.router("inproc://factory-jobs", pattern=ZMQPattern.PUSH_PULL), PushPullRouter
)
assert_type(
    broker.router("inproc://factory-events", pattern=ZMQPattern.PUB_SUB), PubSubRouter
)
assert_type(
    broker.router("inproc://factory-rpc", pattern=ZMQPattern.REQ_REP), ReqRepRouter
)
