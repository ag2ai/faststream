import asyncio
from typing import Annotated

import pytest
import zmq.asyncio
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from faststream.zmq import ReqRepRouter, TestZMQBroker
from faststream.zmq.fastapi import ZMQRouter
from tests.brokers.zmq.test_transport import endpoint_for

pytestmark = [pytest.mark.zmq]


def suffix() -> str:
    return "!"


@pytest.mark.asyncio()
async def test_http_dependencies_and_zmq() -> None:
    router = ZMQRouter(endpoint_aliases={"rpc": "inproc://fastapi-rpc"})
    app = FastAPI()

    rpc = ReqRepRouter("rpc")

    @rpc.subscriber()
    async def handle(value: str, ending: Annotated[str, Depends(suffix)]) -> str:
        return value + ending

    router.include_router(rpc)

    @router.post("/request")
    async def request(value: str) -> str:
        response = await router.broker.request(value, "rpc")
        body = await response.decode()
        assert isinstance(body, str)
        return body

    app.include_router(router)
    app.dependency_overrides[suffix] = lambda: "?"
    async with TestZMQBroker(router.broker):
        with TestClient(app) as client:
            assert client.post("/request", params={"value": "hello"}).json() == "hello?"
            assert client.get("/asyncapi.json").json()["asyncapi"] == "3.0.0"
        handle.mock.assert_called_once_with("hello")


@pytest.mark.connected()
@pytest.mark.parametrize("transport", ("tcp", "inproc"))
def test_real_lifespan(transport: str) -> None:
    context = zmq.asyncio.Context()
    endpoint = endpoint_for(context, transport)
    router = ZMQRouter(endpoint_aliases={"a": endpoint}, zmq_context=context)
    app = FastAPI()
    received = asyncio.Event()
    bodies: list[str] = []

    @router.subscriber("a")
    async def handle(value: str) -> None:
        bodies.append(value)
        received.set()

    @router.post("/send")
    async def send(value: str) -> str:
        await router.broker.publish(value, "a")
        await asyncio.wait_for(received.wait(), 2)
        return "ok"

    app.include_router(router)
    try:
        with TestClient(
            app, backend_options={"loop_factory": asyncio.SelectorEventLoop}
        ) as client:
            assert client.post("/send", params={"value": "hello"}).json() == "ok"
        assert bodies == ["hello"]
        assert not context.closed
        socket = context.socket(7)
        socket.bind(endpoint)
        socket.close(0)
    finally:
        context.term()
