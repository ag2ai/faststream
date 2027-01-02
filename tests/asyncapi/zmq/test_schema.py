from typing import Any

import pytest

from faststream import FastStream
from faststream.asgi import AsgiFastStream
from faststream.asgi.factories.asyncapi.try_it_out import TryItOutProcessor
from faststream.specification import AsyncAPI
from faststream.zmq.config import ZMQPattern
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq]


class TestTransportSchema(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub-sub"),
            pytest.param(ZMQPattern.REQ_REP, id="req-rep"),
        ),
    )
    def test_transport_schema(self, version: str, pattern: ZMQPattern) -> None:
        broker = self.get_broker(
            endpoint_aliases={
                "p_in": "inproc://in",
                "p_out": "tcp://127.0.0.1:5556",
                "p_hidden": "inproc://hidden",
            },
        )
        incoming = broker.router("p_in", pattern=pattern)
        outgoing = broker.router("p_out", pattern=pattern)

        outgoing.publisher()

        @incoming.subscriber(description="Consume request")
        async def handle(name: str, user_id: int) -> str:
            return name + str(user_id)

        broker.router("p_hidden", pattern=pattern).publisher(include_in_schema=False)
        app = FastStream(broker, specification=AsyncAPI(schema_version=version))
        first = app.schema.to_specification().to_jsonable()
        assert first == app.schema.to_specification().to_jsonable()
        channels = first["channels"]
        separator = "::" if pattern == ZMQPattern.PUB_SUB else ":"
        assert set(channels) == {f"p_in{separator}Handle", f"p_out{separator}Publisher"}
        for key, channel in channels.items():
            endpoint = (
                "inproc://in" if key.endswith(":Handle") else "tcp://127.0.0.1:5556"
            )
            assert "bindings" not in channel
            assert f"endpoint: {endpoint}" in channel["description"]
            assert f"pattern: {pattern}" in channel["description"]
            frames = "[topic, body]" if pattern == ZMQPattern.PUB_SUB else "[body]"
            assert f"frames: {frames}" in channel["description"]
            server_refs = channel["servers"]
            assert len(server_refs) == 1
            name = (
                server_refs[0]["$ref"].split("/")[-1]
                if version == "3.0.0"
                else server_refs[0]
            )
            server = first["servers"][name]
            assert server["protocol"] == "zmq"
            if version == "3.0.0":
                assert channel["address"] == (
                    "" if pattern == ZMQPattern.PUB_SUB else key.split(":")[0]
                )
                assert server["host"] == endpoint.split("://")[1]
            else:
                assert server["url"] == endpoint
        messages: Any = first["components"]["messages"]
        assert all(
            "headers" not in msg and "correlationId" not in msg
            for msg in messages.values()
        )

    @pytest.mark.asyncio()
    async def test_publish_does_not_declare_channel(self) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://a"})

        async with self.patch_broker(broker) as client:
            await client.publish("hello", "a")
        assert (
            FastStream(broker).schema.to_specification().to_jsonable()["channels"] == {}
        )

    def test_same_host_with_different_transports(self) -> None:
        aliases = {"a": "tcp://localhost:5555", "b": "inproc://localhost:5555"}
        broker = self.get_broker(endpoint_aliases=aliases)
        for alias in aliases:
            broker.publisher(alias)
        app = FastStream(broker, specification=AsyncAPI(schema_version="3.0.0"))
        schema = app.schema.to_specification().to_jsonable()
        assert len(schema["servers"]) == 2
        for alias, url in aliases.items():
            (reference,) = schema["channels"][f"{alias}:Publisher"]["servers"]
            name = reference["$ref"].split("/")[-1]
            assert schema["servers"][name]["x-zmq-endpoint"] == url

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    async def test_servers_only_include_visible_channels(self, version: str) -> None:
        broker = self.get_broker(endpoint_aliases={"unused": "inproc://unused"})
        broker.publisher("inproc://visible")
        broker.subscriber("inproc://hidden", include_in_schema=False)
        broker.router("inproc://private", include_in_schema=False).publisher()
        app = FastStream(broker, specification=AsyncAPI(schema_version=version))
        async with self.patch_broker(broker):
            await broker.publish("hello", "inproc://runtime")
        schema = app.schema.to_specification().to_jsonable()
        assert len(schema["servers"]) == 1
        assert broker.specification.url == ["inproc://visible"]


class TestChannelIdentity(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    def test_pubsub_channel_keys_preserve_colons(self, version: str) -> None:
        broker = self.get_broker()
        for endpoint, topic in (
            ("inproc://events", "user:created"),
            ("inproc://events:user", "created"),
        ):
            router = broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
            router.publisher(topic)
            router.subscriber(topic)
        app = FastStream(broker, specification=AsyncAPI(schema_version=version))
        schema = app.schema.to_specification().to_jsonable()
        assert len(schema["channels"]) == 4

    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.REQ_REP, id="req-rep"),
        ),
    )
    def test_endpoint_keys_preserve_slashes(self, pattern: ZMQPattern) -> None:
        broker = self.get_broker()
        for endpoint in ("inproc://foo/bar", "inproc://foo.bar"):
            router = broker.router(endpoint, pattern=pattern)
            router.publisher()
            router.subscriber()
        schema = (
            FastStream(broker, specification=AsyncAPI(schema_version="3.0.0"))
            .schema.to_specification()
            .to_jsonable()
        )
        assert len(schema["channels"]) == 4
        assert len(schema["operations"]) == 4


class TestInteractiveDocumentation(ZMQMemoryTestcaseConfig):
    @pytest.mark.asyncio()
    async def test_unsupported_interactive_actions(self) -> None:
        broker = self.get_broker()
        broker.subscriber("inproc://jobs")
        result = await TryItOutProcessor(broker).process({
            "channelName": "inproc%3A%2F%2Fjobs:Subscriber",
            "message": {"message": "data"},
            "options": {},
        })
        assert result.status_code == 501
        app = AsgiFastStream(broker, asyncapi_path="/asyncapi")
        assert "/asyncapi/try" not in {path for path, _ in app.routes}


class TestEndpointDescription(ZMQMemoryTestcaseConfig):
    def test_opaque_inproc_endpoint(self) -> None:
        address = "inproc://workers[0]"
        broker = self.get_broker()

        @broker.subscriber(address)
        async def handle(data: str) -> None:
            pass

        app = FastStream(broker, specification=AsyncAPI(schema_version="3.0.0"))
        schema = app.schema.to_specification().to_jsonable()
        assert schema["servers"]["development"]["x-zmq-endpoint"] == address
        channel = next(iter(schema["channels"].values()))
        assert channel["servers"] == [{"$ref": "#/servers/development"}]

    @pytest.mark.parametrize(
        "version", (pytest.param("2.6.0", id="v2"), pytest.param("3.0.0", id="v3"))
    )
    def test_titled_pub_sub_channels(self, version: str) -> None:
        broker = self.get_broker()
        router = broker.router(
            "inproc://events", pattern=ZMQPattern.PUB_SUB, prefix="store."
        )
        router.publisher("orders.created", title="Created")

        @router.subscriber("orders.", title="AllOrders")
        async def handle(body: str) -> None: ...

        app = FastStream(broker, specification=AsyncAPI(schema_version=version))
        channels = app.schema.to_specification().to_jsonable()["channels"]
        assert "topic: 'store.orders.created'" in channels["Created"]["description"]
        assert "topic prefix: 'store.orders.'" in channels["AllOrders"]["description"]
