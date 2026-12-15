from typing import Any

import pytest

from faststream._internal.parser import DefaultCodec
from faststream.exceptions import FeatureNotSupportedException, SetupError
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.config import resolve_aliases
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.parser import ZMQParser, encode_frames

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


@pytest.mark.parametrize("body", (b"\x00\xff", "hello", {"name": "John", "user_id": 1}))
@pytest.mark.parametrize("has_topic_frame", (False, True))
async def test_native_frames(body: Any, has_topic_frame: bool) -> None:
    payload, _ = await DefaultCodec().encode(body)
    frames = encode_frames(payload, topic="a", has_topic_frame=has_topic_frame)
    assert frames == ([b"a", payload] if has_topic_frame else [payload])
    message = await ZMQParser().parse_message(
        ZMQRawMessage(frames=frames, topic="a", has_topic_frame=has_topic_frame)
    )
    assert (
        await ZMQParser().decode_message(message),
        message.headers,
        message.content_type,
        message.correlation_id,
    ) == (body, {}, None, "")


@pytest.mark.parametrize(
    "frames", ([], [b"a", b"body"], [b"version", b"metadata", b"body"])
)
async def test_invalid_wire(frames: list[bytes]) -> None:
    with pytest.raises(ValueError, match="ZeroMQ"):
        await ZMQParser().parse_message(ZMQRawMessage(frames=frames, topic="a"))


@pytest.mark.parametrize("frames", ([], [b"body"], [b"a", b"metadata", b"body"]))
async def test_invalid_pubsub_wire(frames: list[bytes]) -> None:
    with pytest.raises(ValueError, match="ZeroMQ"):
        await ZMQParser().parse_message(
            ZMQRawMessage(frames=frames, topic="a", has_topic_frame=True)
        )


async def test_routes() -> None:
    assert (
        resolve_aliases({"topic": "inproc://test"})["topic"].endpoint == "inproc://test"
    )
    with pytest.raises(SetupError):
        resolve_aliases({"topic": "http://bad"})


@pytest.mark.parametrize("metadata", ({"headers": {"x": "1"}}, {"correlation_id": "123"}))
async def test_unsupported_metadata(metadata: Any) -> None:
    broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://metadata"})
    publisher = broker.publisher("rpc")
    async with TestZMQBroker(broker) as client:
        for call in (
            client.publish,
            client.request,
            publisher.publish,
            publisher.request,
        ):
            with pytest.raises(FeatureNotSupportedException):
                await call("hello", "rpc", **metadata)


async def test_publisher_default_headers_are_rejected() -> None:
    broker = ZMQBroker(endpoint_aliases={"test": "inproc://metadata-default"})
    publisher = broker.publisher("test", headers={"x": "1"})
    async with TestZMQBroker(broker):
        with pytest.raises(FeatureNotSupportedException, match="headers"):
            await publisher.publish("hello")
