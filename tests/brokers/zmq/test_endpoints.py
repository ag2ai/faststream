import asyncio
from uuid import uuid4

import pytest

from faststream import FastStream
from faststream.exceptions import SetupError
from faststream.specification import AsyncAPI
from faststream.zmq.annotations import Socket
from faststream.zmq.config import ZMQPattern
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestLiteralEndpoint(ZMQMemoryTestcaseConfig):
    async def test_fake_literal_addresses_ignore_router_prefix(self) -> None:
        broker = self.get_broker()
        first, second = "inproc://input", "inproc://output"

        incoming = broker.router(first, prefix="ignored_")
        outgoing = broker.router(second)

        @incoming.subscriber()
        @outgoing.publisher()
        async def handle(name: str, user_id: int) -> str:
            assert (name, user_id) == ("John", 1)
            return "Hi!"

        @outgoing.subscriber()
        async def response(body: str) -> None:
            assert body == "Hi!"

        async with self.patch_broker(broker) as client:
            await client.publish({"name": "John", "user_id": 1}, first)
            handle.mock.assert_called_once_with({"name": "John", "user_id": 1})
            response.mock.assert_called_once_with("Hi!")


class TestConnectedLiteralEndpoint(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_tcp_to_inproc_without_aliases(self, unused_tcp_port: int) -> None:
        first = f"tcp://127.0.0.1:{unused_tcp_port}"
        second = f"inproc://{uuid4()}"
        broker = self.get_broker()
        completed = asyncio.Event()

        incoming = broker.router(first, prefix="ignored_")
        outgoing = broker.router(second)

        @incoming.subscriber()
        @outgoing.publisher()
        async def handle(name: str, user_id: int) -> str:
            assert (name, user_id) == ("John", 1)
            return "Hi!"

        @outgoing.subscriber()
        async def response(body: str) -> None:
            assert body == "Hi!"
            completed.set()

        try:
            await broker.start()
            async with self.get_broker() as client:
                await client.publish({"name": "John", "user_id": 1}, first)
                await asyncio.wait_for(completed.wait(), 2)
        finally:
            await broker.stop()


class TestEndpointAliases(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_alias_and_address_share_one_receiver(self, with_real: bool) -> None:
        endpoint = f"inproc://{uuid4()}"
        broker = self.get_broker(endpoint_aliases={"work": endpoint})
        seen: list[tuple[str, str]] = []
        done = asyncio.Event()

        @broker.subscriber("work")
        async def alias(body: str) -> None:
            seen.append(("alias", body))
            if len(seen) == 2:
                done.set()

        @broker.subscriber(endpoint)
        async def direct(body: str) -> None:
            seen.append(("direct", body))
            if len(seen) == 2:
                done.set()

        async with self.patch_broker(broker, with_real=with_real) as client:
            await client.publish("one", "work")
            await client.publish("two", endpoint)
            await asyncio.wait_for(done.wait(), 2)
            assert sorted(label for label, _ in seen) == ["alias", "direct"]
            assert [body for _, body in seen] == ["one", "two"]

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_request_literal_address_inherits_route_options(
        self, with_real: bool
    ) -> None:
        endpoint = f"inproc://{uuid4()}"
        broker = self.get_broker(endpoint_aliases={"rpc": endpoint})

        @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()
        async def handle(body: str) -> str:
            return body + "!"

        publisher = broker.router(endpoint, pattern=ZMQPattern.REQ_REP).publisher()
        async with self.patch_broker(broker, with_real=with_real) as client:
            result = await publisher.request("hello")
            assert (await result.decode(), result.raw_message.topic) == (
                "hello!",
                endpoint,
            )
            assert await (await client.request("next", endpoint)).decode() == "next!"


class TestConnectedEndpointAliases(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_literal_pubsub_uses_broker_defaults(self) -> None:
        endpoint = f"inproc://{uuid4()}"
        router = self.get_router(endpoint)
        broker = self.get_broker(routers=[router])
        done = asyncio.Event()

        @router.subscriber()
        async def handle(body: bytes) -> None:
            assert body == b"hello"
            done.set()

        try:
            await broker.start()
            await publish_until(
                lambda: broker.publish(b"hello", endpoint, topic=""), done
            )
        finally:
            await broker.stop()


class TestEndpointSchema(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    async def test_literal_addresses_in_schema_before_connect(self, version: str) -> None:
        broker = self.get_broker()
        endpoint = "inproc://schema-endpoint"

        router = broker.router(endpoint, prefix="ignored_")

        @router.subscriber()
        @router.publisher()
        async def handle(body: str) -> str:
            return body

        schema = (
            FastStream(broker, specification=AsyncAPI(schema_version=version))
            .schema.to_specification()
            .to_jsonable()
        )
        assert len(schema["channels"]) == 2
        assert len(schema["servers"]) == 1
        assert all(
            f"endpoint: {endpoint}" in channel["description"]
            for channel in schema["channels"].values()
        )
        if version == "3.0.0":
            assert {channel["address"] for channel in schema["channels"].values()} == {
                endpoint
            }
        else:
            assert schema["servers"]["development"]["url"] == endpoint
        assert not await broker.ping()


class TestEndpointValidation(ZMQMemoryTestcaseConfig):
    async def test_invalid_explicit_address_and_unknown_alias(self) -> None:
        broker = self.get_broker()
        with pytest.raises(SetupError, match="Unknown ZeroMQ endpoint alias"):
            await broker.publish("hello", "unknown")
        with pytest.raises(SetupError, match="endpoint must use"):
            await broker.publish("hello", "udp://127.0.0.1:5555")

    async def test_ambiguous_address_options_are_rejected(self) -> None:
        endpoint = "inproc://ambiguous"
        broker = self.get_broker(endpoint_aliases={"first": endpoint, "second": endpoint})
        broker.router("first").subscriber()
        broker.router("second", pattern=ZMQPattern.PUB_SUB).subscriber("a")
        with pytest.raises(SetupError, match="Conflicting ZeroMQ patterns"):
            await broker.start()


class TestAliasRecovery(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_alias_receiver_recovers_with_literal_address(self) -> None:

        endpoint = f"inproc://{uuid4()}"
        broker = self.get_broker(endpoint_aliases={"rpc": endpoint})

        async def handle(body: str, socket: Socket) -> str:
            if body == "close":
                socket.close(0)
            return body

        broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber()(handle)
        broker.router(endpoint, pattern=ZMQPattern.REQ_REP).subscriber()(handle)
        try:
            await broker.start()
            with pytest.raises(asyncio.TimeoutError):
                await broker.request("close", endpoint, timeout=0.05)
            assert (
                await (await broker.request("next", endpoint, timeout=2)).decode()
                == "next"
            )
        finally:
            await broker.stop()
