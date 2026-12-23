from unittest.mock import AsyncMock, MagicMock

import pytest

from faststream.redis import BinaryMessageFormatV1
from faststream.redis.configs.state import RedisClusterConnectionState
from faststream.redis.exceptions import UnreachablePathError
from faststream.redis.publisher.producer import RedisClusterFastProducer
from faststream.redis.response import RedisPublishCommand
from faststream.response.publish_type import PublishType

ENCODED_MESSAGE = (
    b"\x89BIN\r\n\x1a\n\x00\x01\x00\x00\x00\x12\x00\x00\x00("
    b"\x00\x01\x00\x0ecorrelation_id\x00\x02idhello"
)


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestProducer:
    def get_producer(self) -> tuple[RedisClusterFastProducer, MagicMock]:
        state = MagicMock(spec=RedisClusterConnectionState)
        state.client = AsyncMock()
        state.pubsub.return_value = AsyncMock()
        producer = RedisClusterFastProducer(
            connection=state,
            cluster_state=state,
            parser=None,
            decoder=None,
            message_format=BinaryMessageFormatV1,
            serializer=None,
        )
        return producer, state

    async def test_publish_channel(self) -> None:
        producer, state = self.get_producer()
        command = RedisPublishCommand(
            b"hello",
            correlation_id="id",
            channel="events",
            _publish_type=PublishType.PUBLISH,
        )
        state.sync_publish.return_value = 2

        assert await producer.publish(command) == 2
        state.sync_publish.assert_awaited_once_with("events", ENCODED_MESSAGE)

    async def test_publish_list(self) -> None:
        producer, state = self.get_producer()
        command = RedisPublishCommand(
            b"hello", correlation_id="id", list="jobs", _publish_type=PublishType.PUBLISH
        )
        state.client.rpush.return_value = 3

        assert await producer.publish(command) == 3
        state.client.rpush.assert_awaited_once_with("jobs", ENCODED_MESSAGE)

    async def test_publish_stream(self) -> None:
        producer, state = self.get_producer()
        command = RedisPublishCommand(
            b"hello",
            correlation_id="id",
            stream="log",
            maxlen=50,
            _publish_type=PublishType.PUBLISH,
        )
        state.client.xadd.return_value = b"1-0"

        assert await producer.publish(command) == b"1-0"
        state.client.xadd.assert_awaited_once_with(
            name="log", fields={"__data__": ENCODED_MESSAGE}, maxlen=50
        )

    async def test_publish_to_unreachable_destination(self) -> None:
        producer, _ = self.get_producer()
        command = RedisPublishCommand(
            "hello", channel="events", _publish_type=PublishType.PUBLISH
        )
        command.destination_type = None  # type: ignore[assignment]
        with pytest.raises(UnreachablePathError):
            await producer.publish(command)

    async def test_request_to_unreachable_destination(self) -> None:
        producer, state = self.get_producer()
        command = RedisPublishCommand(
            "hello", channel="events", _publish_type=PublishType.REQUEST
        )
        command.destination_type = None  # type: ignore[assignment]
        with pytest.raises(UnreachablePathError):
            await producer.request(command)

        subscription = state.pubsub.return_value
        subscription.unsubscribe.assert_awaited_once()
        subscription.aclose.assert_awaited_once()
