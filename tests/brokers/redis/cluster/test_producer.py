from unittest.mock import AsyncMock, MagicMock

import pytest

from faststream.redis import BinaryMessageFormatV1
from faststream.redis.configs.state import RedisClusterConnectionState
from faststream.redis.exceptions import UnreachablePathError
from faststream.redis.publisher.producer import RedisClusterFastProducer
from faststream.redis.response import RedisPublishCommand
from faststream.response.publish_type import PublishType


async def encoded_message() -> bytes:
    return await BinaryMessageFormatV1.encode(
        message=b"hello", headers=None, reply_to="", correlation_id="id"
    )


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestProducer:
    @pytest.fixture()
    def state(self) -> MagicMock:
        connection = MagicMock(spec=RedisClusterConnectionState)
        connection.client = AsyncMock()
        connection.pubsub.return_value = AsyncMock()
        return connection

    @pytest.fixture()
    def producer(self, state: MagicMock) -> RedisClusterFastProducer:
        return RedisClusterFastProducer(
            connection=state,
            cluster_state=state,
            parser=None,
            decoder=None,
            message_format=BinaryMessageFormatV1,
            serializer=None,
        )

    async def test_publish_channel(
        self, producer: RedisClusterFastProducer, state: MagicMock
    ) -> None:
        command = RedisPublishCommand(
            b"hello",
            correlation_id="id",
            channel="events",
            _publish_type=PublishType.PUBLISH,
        )
        state.sync_publish.return_value = 2

        assert await producer.publish(command) == 2
        state.sync_publish.assert_awaited_once_with("events", await encoded_message())

    async def test_publish_list(
        self, producer: RedisClusterFastProducer, state: MagicMock
    ) -> None:
        command = RedisPublishCommand(
            b"hello", correlation_id="id", list="jobs", _publish_type=PublishType.PUBLISH
        )
        state.client.rpush.return_value = 3

        assert await producer.publish(command) == 3
        state.client.rpush.assert_awaited_once_with("jobs", await encoded_message())

    async def test_publish_stream(
        self, producer: RedisClusterFastProducer, state: MagicMock
    ) -> None:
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
            name="log", fields={"__data__": await encoded_message()}, maxlen=50
        )

    async def test_publish_to_unreachable_destination(
        self,
        producer: RedisClusterFastProducer,
    ) -> None:
        command = RedisPublishCommand(
            "hello", channel="events", _publish_type=PublishType.PUBLISH
        )
        command.destination_type = None  # type: ignore[assignment]
        with pytest.raises(UnreachablePathError):
            await producer.publish(command)

    async def test_request_to_unreachable_destination(
        self, producer: RedisClusterFastProducer, state: MagicMock
    ) -> None:
        command = RedisPublishCommand(
            "hello", channel="events", _publish_type=PublishType.REQUEST
        )
        command.destination_type = None  # type: ignore[assignment]
        with pytest.raises(UnreachablePathError):
            await producer.request(command)

        subscription = state.pubsub.return_value
        subscription.unsubscribe.assert_awaited_once()
        subscription.aclose.assert_awaited_once()
