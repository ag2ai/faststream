import asyncio

import pytest
from fastapi.testclient import TestClient

from docs.docs_src.zmq import basic, client, fastapi, native, pubsub, rpc, shared_context
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestDocumentationExamples(ZMQMemoryTestcaseConfig):
    async def test_router_example(self) -> None:
        async with self.patch_broker(basic.broker):
            await basic.send()
            basic.handle.mock.assert_called_once_with({"name": "John", "user_id": 1})
            basic.handle_response.mock.assert_called_once_with("Hi!")

    async def test_rpc_example(self) -> None:
        async with self.patch_broker(rpc.broker):
            assert await rpc.request() == "Hi, John!"

    async def test_pubsub_example(self) -> None:
        async with self.patch_broker(pubsub.broker) as broker:
            await broker.publish("hello", "tcp://127.0.0.1:5557", topic="events.created")
            pubsub.handle.mock.assert_called_once_with("hello")

    async def test_fastapi_example(self) -> None:
        async with self.patch_broker(fastapi.router.broker):
            with TestClient(fastapi.app) as http:
                assert http.get("/hello/John").json() == "Hi, John!"


class TestConnectedDocumentationExamples(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_shared_context_and_native_examples(self) -> None:
        assert await shared_context.exchange() == "Hi!"
        assert await native.native_exchange() == b"hello"

    @pytest.mark.connected()
    async def test_standalone_client_example(self, unused_tcp_port: int) -> None:
        endpoint = f"tcp://127.0.0.1:{unused_tcp_port}"
        broker = self.get_broker(endpoint_aliases={"test-topic": endpoint})
        received = asyncio.Event()

        @broker.subscriber("test-topic")
        async def handle(name: str, user_id: int) -> None:
            assert (name, user_id) == ("John", 1)
            received.set()

        try:
            await broker.start()
            await client.publish(endpoint)
            await asyncio.wait_for(received.wait(), 2)
        finally:
            await broker.stop()
