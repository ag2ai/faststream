from typing import Any
from unittest.mock import call

import pytest

from faststream.redis import ListSub, PubSub, StreamSub
from faststream.redis.testing import FakeProducer
from tests.brokers.base.testclient import BrokerTestclientTestcase
from tests.brokers.redis.basic import RedisClusterMemoryTestcaseConfig
from tests.brokers.redis.call_assertions import RedisCallAssertionsTestcase


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestClusterTestClient(
    RedisClusterMemoryTestcaseConfig,
    RedisCallAssertionsTestcase,
    BrokerTestclientTestcase,
):
    """TestClient tests for RedisClusterBroker (memory-based)."""

    @pytest.mark.connected()
    async def test_broker_with_real_patches_publishers_and_subscribers(
        self,
        queue: str,
    ) -> None:
        await super().test_broker_with_real_patches_publishers_and_subscribers(queue)

    async def test_broker_gets_patched_attrs_within_cm(self) -> None:
        await super().test_broker_gets_patched_attrs_within_cm(FakeProducer)

    async def test_pub_sub_pattern(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("test.{name}")
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            assert await (await br.request(1, "test.name.useless")).decode() == 1
            handler.mock.assert_called_once_with(1)

    async def test_pub_sub_question_mark_pattern(self) -> None:
        """Regression for https://github.com/ag2ai/faststream/issues/3368."""
        broker = self.get_broker()

        @broker.subscriber(PubSub("logs.?", pattern=True))
        async def handler(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("1", "logs.a")
            await br.publish("2", "logs.ab")

            handler.mock.assert_called_once_with("1")

    async def test_pub_sub_character_class_pattern(self) -> None:
        """Regression for https://github.com/ag2ai/faststream/issues/3368."""
        broker = self.get_broker()

        @broker.subscriber(PubSub("logs.[ab]", pattern=True))
        async def handler(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("1", "logs.a")
            await br.publish("2", "logs.b")
            await br.publish("3", "logs.c")
            await br.publish("4", "logs.[ab]")

            handler.mock.assert_has_calls([call("1"), call("2")])
            assert handler.mock.call_count == 2

    async def test_list(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=queue)
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            assert await (await br.request(1, list=queue)).decode() == 1
            handler.mock.assert_called_once_with(1)

    async def test_batch_pub_by_default_pub(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def m(_: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish("hello", list=queue)
            m.mock.assert_called_once_with(["hello"])

    async def test_batch_pub_by_pub_batch(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def m(_: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish_batch("hello", list=queue)
            m.mock.assert_called_once_with(["hello"])

    async def test_batch_publisher_mock(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        batch_list = ListSub(queue + "1", batch=True)
        publisher = broker.publisher(list=batch_list)

        @publisher
        @broker.subscriber(channel=queue)
        async def m(_: Any) -> Any:
            return 1, 2, 3

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            m.mock.assert_called_once_with("hello")
            publisher.mock.assert_called_once_with([1, 2, 3])

    async def test_stream(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=queue)
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            assert await (await br.request(1, stream=queue)).decode() == 1
            handler.mock.assert_called_once_with(1)

    async def test_stream_batch_pub_by_default_pub(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, batch=True))
        async def m(_: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)
            m.mock.assert_called_once_with(["hello"])

    async def test_stream_publisher(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        batch_stream = StreamSub(queue + "1")
        publisher = broker.publisher(stream=batch_stream)

        @publisher
        @broker.subscriber(channel=queue)
        async def m(_: Any) -> Any:
            return 1, 2, 3

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            m.mock.assert_called_once_with("hello")
            publisher.mock.assert_called_once_with([1, 2, 3])

    async def test_publish_to_none(self) -> None:
        broker = self.get_broker()

        async with self.patch_broker(broker) as br:
            with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
                await br.publish("hello")

    @pytest.mark.connected()
    async def test_with_real_testclient(
        self,
    ) -> None:
        pytest.skip("Real-cluster testclient requires running cluster")

    @pytest.mark.connected()
    async def test_real_respect_middleware(self) -> None:
        pytest.skip("Real-cluster middleware test requires running cluster")
