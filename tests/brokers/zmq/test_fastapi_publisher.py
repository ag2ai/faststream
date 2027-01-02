import pytest
from fastapi import FastAPI

from faststream.zmq import (
    ReqRepRouter,
)
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestFastAPIPublisher(ZMQMemoryTestcaseConfig):
    async def test_fastapi_publisher_object(self) -> None:
        router = self.get_fastapi_router(
            endpoint_aliases={"a": "inproc://fastapi-publisher"}
        )
        publisher = router.publisher("a")
        async with self.patch_broker(router.broker):
            await publisher.publish("hello")
            publisher.mock.assert_called_once_with("hello")

    async def test_fastapi_literal_endpoint_without_aliases(self) -> None:

        endpoint = "inproc://fastapi-direct"
        router = self.get_fastapi_router()

        rpc = self.get_router(ReqRepRouter, endpoint)

        @rpc.subscriber()
        async def handle(body: str) -> str:
            return body + "!"

        router.include_router(rpc)

        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker) as client:
            assert await (await client.request("hello", endpoint)).decode() == "hello!"

    async def test_fastapi_pubsub_endpoint_options(self) -> None:
        router = self.get_fastapi_router()
        events = self.get_router("inproc://fastapi-events")
        publisher = events.publisher("events.created")

        @events.subscriber("events.")
        async def handle(message: str) -> None:
            assert message == "hello"

        router.include_router(events)
        async with self.patch_broker(router.broker):
            await publisher.publish("hello")
            handle.mock.assert_called_once_with("hello")

    async def test_fastapi_includes_pattern_router(self) -> None:
        router = self.get_fastapi_router(
            endpoint_aliases={"rpc": "inproc://fastapi-pattern"}
        )
        requests = self.get_router(ReqRepRouter, "rpc")

        @requests.subscriber()
        async def handle(message: str) -> str:
            return message + "!"

        router.include_router(requests)
        requester = requests.publisher()
        async with self.patch_broker(router.broker):
            assert await (await requester.request("hello")).decode() == "hello!"


class TestConnectedFastAPIPublisher(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_external_context_is_shared_with_fastapi(self) -> None:
        context = self.context
        router = self.get_fastapi_router()
        async with router.broker:
            assert (await router.broker.connect()).context is context
        assert not context.closed
