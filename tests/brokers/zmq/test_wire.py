from typing import Any

import pytest

from faststream._internal.parser import DefaultCodec
from faststream.exceptions import FeatureNotSupportedException, SetupError
from faststream.zmq.config import resolve_aliases
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.parser import ZMQParser, encode_frames
from tests.brokers.zmq.basic import ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestWireFormat(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "body",
        (
            pytest.param(b"\x00\xff", id="binary"),
            pytest.param("hello", id="text"),
            pytest.param({"name": "John", "user_id": 1}, id="object"),
        ),
    )
    @pytest.mark.parametrize(
        "has_topic_frame",
        (pytest.param(False, id="body"), pytest.param(True, id="topic-and-body")),
    )
    async def test_native_frames(self, body: Any, has_topic_frame: bool) -> None:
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
        "frames",
        (
            pytest.param([], id="0-frames"),
            pytest.param([b"a", b"body"], id="2-frames"),
            pytest.param([b"version", b"metadata", b"body"], id="3-frames"),
        ),
    )
    async def test_invalid_wire(self, frames: list[bytes]) -> None:
        with pytest.raises(ValueError, match="ZeroMQ"):
            await ZMQParser().parse_message(ZMQRawMessage(frames=frames, topic="a"))

    @pytest.mark.parametrize(
        "frames",
        (
            pytest.param([], id="0-frames"),
            pytest.param([b"body"], id="1-frames"),
            pytest.param([b"a", b"metadata", b"body"], id="3-frames"),
        ),
    )
    async def test_invalid_pubsub_wire(self, frames: list[bytes]) -> None:
        with pytest.raises(ValueError, match="ZeroMQ"):
            await ZMQParser().parse_message(
                ZMQRawMessage(frames=frames, topic="a", has_topic_frame=True)
            )


class TestRoutes(ZMQMemoryTestcaseConfig):
    async def test_routes(self) -> None:
        assert (
            resolve_aliases({"topic": "inproc://test"})["topic"].endpoint
            == "inproc://test"
        )
        with pytest.raises(SetupError):
            resolve_aliases({"topic": "http://bad"})


class TestUnsupportedMetadata(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "metadata",
        (
            pytest.param({"headers": {"x": "1"}}, id="headers"),
            pytest.param({"correlation_id": "123"}, id="correlation_id"),
        ),
    )
    async def test_unsupported_metadata(self, metadata: Any) -> None:
        broker = self.get_broker(endpoint_aliases={"rpc": "inproc://metadata"})
        publisher = broker.publisher("rpc")
        async with self.patch_broker(broker) as client:
            for call in (
                client.publish,
                client.request,
                publisher.publish,
                publisher.request,
            ):
                with pytest.raises(FeatureNotSupportedException):
                    await call("hello", "rpc", **metadata)

    async def test_publisher_default_headers_are_rejected(self) -> None:
        broker = self.get_broker(endpoint_aliases={"test": "inproc://metadata-default"})
        publisher = broker.publisher("test", headers={"x": "1"})
        async with self.patch_broker(broker):
            with pytest.raises(FeatureNotSupportedException, match="headers"):
                await publisher.publish("hello")
