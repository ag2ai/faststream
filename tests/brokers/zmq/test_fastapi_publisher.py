import pytest
import zmq.asyncio
from fastapi import FastAPI

from faststream.zmq import (
    PubSubRouter,
    ReqRepRouter,
    TestZMQBroker,
)
from faststream.zmq.fastapi import ZMQRouter

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestFastAPIPublisher:
    async def test_fastapi_publisher_object(self) -> None:
        router = ZMQRouter(endpoint_aliases={"a": "inproc://fastapi-publisher"})
        publisher = router.publisher("a")
        async with TestZMQBroker(router.broker):
            await publisher.publish("hello")
            publisher.mock.assert_called_once_with("hello")

    async def test_external_context_is_shared_with_fastapi(self) -> None:
        context = zmq.asyncio.Context()
        try:
            router = ZMQRouter(zmq_context=context)
            async with router.broker:
                assert (await router.broker.connect()).context is context
            assert not context.closed
        finally:
            context.term()

    async def test_fastapi_literal_endpoint_without_aliases(self) -> None:

        endpoint = "inproc://fastapi-direct"
        router = ZMQRouter()

        rpc = ReqRepRouter(endpoint)

        @rpc.subscriber()
        async def handle(body: str) -> str:
            return body + "!"

        router.include_router(rpc)

        app = FastAPI()
        app.include_router(router)
        async with TestZMQBroker(router.broker) as client:
            assert await (await client.request("hello", endpoint)).decode() == "hello!"

    async def test_fastapi_pubsub_endpoint_options(self) -> None:
        router = ZMQRouter()
        events = PubSubRouter("inproc://fastapi-events")
        publisher = events.publisher("events.created")

        @events.subscriber("events.")
        async def handle(message: str) -> None:
            assert message == "hello"

        router.include_router(events)
        async with TestZMQBroker(router.broker):
            await publisher.publish("hello")
            handle.mock.assert_called_once_with("hello")

    async def test_fastapi_includes_pattern_router(self) -> None:
        router = ZMQRouter(endpoint_aliases={"rpc": "inproc://fastapi-pattern"})
        requests = ReqRepRouter("rpc")

        @requests.subscriber()
        async def handle(message: str) -> str:
            return message + "!"

        router.include_router(requests)
        requester = requests.publisher()
        async with TestZMQBroker(router.broker):
            assert await (await requester.request("hello")).decode() == "hello!"
