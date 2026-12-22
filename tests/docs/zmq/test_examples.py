import asyncio

import pytest
import zmq.asyncio
from fastapi.testclient import TestClient

from docs.docs_src.zmq import basic, client, fastapi, native, pubsub, rpc, shared_context
from faststream.zmq import TestZMQBroker, ZMQBroker

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestDocumentationExamples:
    async def test_router_example(self) -> None:
        async with TestZMQBroker(basic.broker):
            await basic.send()
            basic.handle.mock.assert_called_once_with({"name": "John", "user_id": 1})
            basic.handle_response.mock.assert_called_once_with("Hi!")

    async def test_rpc_example(self) -> None:
        async with TestZMQBroker(rpc.broker):
            assert await rpc.request() == "Hi, John!"

    async def test_pubsub_example(self) -> None:
        async with TestZMQBroker(pubsub.broker) as broker:
            await broker.publish("hello", "tcp://127.0.0.1:5557", topic="events.created")
            pubsub.handle.mock.assert_called_once_with("hello")

    async def test_fastapi_example(self) -> None:
        async with TestZMQBroker(fastapi.router.broker):
            with TestClient(fastapi.app) as http:
                assert http.get("/hello/John").json() == "Hi, John!"

    @pytest.mark.connected()
    async def test_shared_context_and_native_examples(self) -> None:
        assert await shared_context.exchange() == "Hi!"
        assert await native.native_exchange() == b"hello"

    @pytest.mark.connected()
    async def test_standalone_client_example(self, unused_tcp_port: int) -> None:
        context = zmq.asyncio.Context()
        endpoint = f"tcp://127.0.0.1:{unused_tcp_port}"
        broker = ZMQBroker(endpoint_aliases={"test-topic": endpoint}, zmq_context=context)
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
            context.term()
