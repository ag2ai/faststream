from fastapi import FastAPI

from faststream.zmq import ReqRepRouter
from faststream.zmq.fastapi import ZMQRouter

router = ZMQRouter(endpoint_aliases={"hello": "inproc://fastapi"})


rpc = ReqRepRouter("hello")


@rpc.subscriber()
async def hello(name: str) -> str:
    return f"Hi, {name}!"


router.include_router(rpc)


@router.get("/hello/{name}")
async def request(name: str) -> str:
    response = await router.broker.request(name, "hello")
    body = await response.decode()
    assert isinstance(body, str)
    return body


app = FastAPI()
app.include_router(router)
