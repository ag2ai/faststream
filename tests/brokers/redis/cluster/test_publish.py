import pytest

from faststream.redis import BinaryMessageFormatV1, StreamSub
from tests.brokers.redis.base.publish import RedisPublishTestcase

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestPublish(RedisClusterTestcaseConfig, RedisPublishTestcase):
    timeout = 10.0


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestPipelineWarnings(RedisClusterTestcaseConfig):
    async def test_channel_publish_ignores_pipeline(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(channel=queue)

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            async with client.pipeline() as pipeline:
                with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                    await broker.publish("hello", channel=queue, pipeline=pipeline)
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                assert await message.decode() == "hello"

    async def test_stream_publish_ignores_pipeline(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(stream=StreamSub(queue, last_id="0"))

        async with self.patch_broker(broker):
            await broker.start()
            client = await broker.connect()
            async with client.pipeline() as pipeline:
                with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                    await broker.publish("hello", stream=queue, pipeline=pipeline)
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                assert await message.decode() == "hello"

    async def test_explicit_none_pipeline_warns_and_publishes_immediately(
        self, queue: str
    ) -> None:
        broker = self.get_broker()
        async with self.patch_broker(broker):
            client = await broker.connect()
            with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                count = await broker.publish("first", list=queue, pipeline=None)
            assert count == 1
            with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                count = await broker.publish_batch(
                    "second", "third", list=queue, pipeline=None
                )
            assert count == 3
            payloads = await client.lrange(queue, 0, -1)

        assert [BinaryMessageFormatV1.parse(payload)[0] for payload in payloads] == [
            b"first",
            b"second",
            b"third",
        ]

    async def test_pipeline_warns_and_publishes_immediately(self, queue: str) -> None:
        broker = self.get_broker()
        async with self.patch_broker(broker):
            client = await broker.connect()
            async with client.pipeline() as pipeline:
                with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                    count = await broker.publish("first", list=queue, pipeline=pipeline)
                assert count == 1
                with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
                    count = await broker.publish_batch(
                        "second", "third", list=queue, pipeline=pipeline
                    )
                assert count == 3
                payloads = await client.lrange(queue, 0, -1)

        assert [BinaryMessageFormatV1.parse(payload)[0] for payload in payloads] == [
            b"first",
            b"second",
            b"third",
        ]
