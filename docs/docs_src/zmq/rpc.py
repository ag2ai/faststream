from faststream import FastStream
from faststream.zmq import ReqRepRouter, ZMQBroker

broker = ZMQBroker(endpoint_aliases={"hello": "inproc://rpc"})
router = ReqRepRouter("hello")
broker.include_router(router)


@router.subscriber()
async def hello(name: str) -> str:
    return f"Hi, {name}!"


app = FastStream(broker)


async def request() -> str:
    response = await broker.request("John", "hello", timeout=2)
    body = await response.decode()
    assert isinstance(body, str)
    return body
