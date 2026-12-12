from typing import Any

import pytest

from faststream import FastStream
from faststream.specification import AsyncAPI
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.config import ZMQPattern

pytestmark = [pytest.mark.zmq]


@pytest.mark.parametrize("version", ("2.6.0", "3.0.0"))
@pytest.mark.parametrize(
    "pattern", (ZMQPattern.PUSH_PULL, ZMQPattern.PUB_SUB, ZMQPattern.REQ_REP)
)
def test_transport_schema(version: str, pattern: ZMQPattern) -> None:
    broker = ZMQBroker(
        endpoint_aliases={
            "p_in": "inproc://in",
            "p_out": "tcp://127.0.0.1:5556",
            "p_hidden": "inproc://hidden",
        },
    )
    incoming = broker.router("p_in", pattern=pattern)
    outgoing = broker.router("p_out", pattern=pattern)

    @incoming.subscriber(description="Consume request")
    @outgoing.publisher()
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
        endpoint = "inproc://in" if key.endswith(":Handle") else "tcp://127.0.0.1:5556"
        assert "bindings" not in channel
        assert f"endpoint: {endpoint}" in channel["description"]
        assert f"pattern: {pattern}" in channel["description"]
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
        "headers" not in msg and "correlationId" not in msg for msg in messages.values()
    )


@pytest.mark.asyncio()
async def test_publish_does_not_declare_channel() -> None:
    broker = ZMQBroker(endpoint_aliases={"a": "inproc://a"})

    async with TestZMQBroker(broker) as client:
        await client.publish("hello", "a")
    assert FastStream(broker).schema.to_specification().to_jsonable()["channels"] == {}
