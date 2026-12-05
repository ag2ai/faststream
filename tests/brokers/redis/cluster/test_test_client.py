from typing import Any
from unittest.mock import MagicMock, call

import pytest
from redis.asyncio import RedisCluster

from faststream import BaseMiddleware
from faststream.redis import BinaryMessageFormatV1, ListSub, StreamSub
from faststream.redis.testing import FakeProducer
from tests.brokers.base.testclient import BrokerTestclientTestcase
from tests.brokers.redis.call_assertions import RedisCallAssertionsTestcase

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestTestclient(
    RedisClusterMemoryTestcaseConfig,
    RedisCallAssertionsTestcase,
    BrokerTestclientTestcase,
):
    @pytest.mark.connected()
    async def test_with_real_testclient(self, queue: str) -> None:
        broker = self.get_broker()
        # Read through a separate client to verify that the publish reached Redis.
        async with (
            self.get_broker() as reader,
            self.patch_broker(broker, with_real=True) as br,
        ):
            await br.publish("hello", list=queue)
            client = await reader.connect()
            payload = await client.lpop(queue)

        assert payload is not None
        assert BinaryMessageFormatV1.parse(payload)[0] == b"hello"

    @pytest.mark.connected()
    async def test_in_memory_context_restores_the_cluster_connection(
        self, queue: str
    ) -> None:
        async with self.get_broker() as broker:
            client = await broker.connect()

            async with self.patch_broker(broker) as br:
                await br.publish("in-memory", list=queue)

            await broker.publish("on Redis", list=queue)
            payload = await client.lpop(queue)
            assert payload is not None
            assert BinaryMessageFormatV1.parse(payload)[0] == b"on Redis"

    async def test_respect_middleware(self, queue: str, mock: MagicMock) -> None:
        class Middleware(BaseMiddleware):
            async def on_receive(self) -> None:
                mock()
                await super().on_receive()

        broker = self.get_broker(middlewares=(Middleware,))

        @broker.subscriber(queue)
        async def first(body: str) -> None: ...

        @broker.subscriber(queue + ".second")
        async def second(body: str) -> None: ...

        async with self.patch_broker(broker, connect_only=True) as br:
            await br.start()
            await br.publish("one", queue)
            await br.publish("two", queue + ".second")
            first.mock.assert_called_once_with("one")
            second.mock.assert_called_once_with("two")

        assert mock.call_args_list == [call(), call()]

    @pytest.mark.connected()
    async def test_real_respect_middleware(self, queue: str, mock: MagicMock) -> None:
        class Middleware(BaseMiddleware):
            async def on_receive(self) -> None:
                mock()
                await super().on_receive()

        broker = self.get_broker(middlewares=(Middleware,))

        @broker.subscriber(queue)
        async def first(body: str) -> None: ...

        @broker.subscriber(queue + ".second")
        async def second(body: str) -> None: ...

        async with self.patch_broker(broker, with_real=True, connect_only=True) as br:
            assert isinstance(await br.connect(), RedisCluster)
            await br.start()
            await br.publish("one", queue)
            await br.publish("two", queue + ".second")
            await first.wait_call(self.timeout)
            await second.wait_call(self.timeout)
            first.mock.assert_called_once_with("one")
            second.mock.assert_called_once_with("two")

        assert mock.call_args_list == [call(), call()]

    async def test_pub_sub_pattern(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("test.{name}")
        async def handler(msg: Any) -> Any:
            return msg

        async with self.patch_broker(broker) as br:
            assert await (await br.request(1, "test.name.useless")).decode() == 1
            handler.mock.assert_called_once_with(1)

    async def test_pub_sub_pattern_matches_whole_channel(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("logs.*.error")
        async def handler(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("1", "logs.app.error")
            await br.publish("2", "logs.app.error.extra")
            await br.publish("3", "logs.app.errors")

            handler.mock.assert_called_once_with("1")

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
        async def m(msg: Any) -> None:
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
        async def m(msg: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish_batch("hello", list=queue)
            m.mock.assert_called_once_with(["hello"])

    async def test_publish_batch_to_single_list(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=queue)
        async def handler(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish_batch(1, "hi", {"n": 2}, list=queue)
            assert handler.mock.call_args_list == [call(1), call("hi"), call({"n": 2})]

    async def test_batch_publisher_mock(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        batch_list = ListSub(queue + "1", batch=True)
        publisher = broker.publisher(list=batch_list)

        @publisher
        @broker.subscriber(queue)
        async def m(msg: Any) -> Any:
            return 1, 2, 3

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            m.mock.assert_called_once_with("hello")
            publisher.mock.assert_called_once_with([1, 2, 3])

    @pytest.mark.parametrize(
        "returned",
        (pytest.param(None, id="None"), pytest.param([], id="Empty Sequence")),
    )
    async def test_batch_publisher_empty_result_matches_default_publisher(
        self,
        queue: str,
        returned: Any,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3056.

        An empty result publishes one empty message, exactly as a non-batch
        publisher does.
        """
        broker = self.get_broker()

        batch_publisher = broker.publisher(list=ListSub(queue + "1", batch=True))
        default_publisher = broker.publisher(list=queue + "2")

        @batch_publisher
        @broker.subscriber(queue)
        async def batched(msg: Any) -> Any:
            return returned

        @default_publisher
        @broker.subscriber(queue + "3")
        async def single(msg: Any) -> None:
            return None

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            await br.publish("hello", queue + "3")

            default_publisher.mock.assert_called_once_with(b"")
            # Redis batch subscribers decode every element to `str`, so the same
            # empty message on the wire is observed as `""` rather than `b""`.
            batch_publisher.mock.assert_called_once_with([""])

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
        async def m(msg: Any) -> None:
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
        @broker.subscriber(queue)
        async def m(msg: Any) -> Any:
            return 1, 2, 3

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            m.mock.assert_called_once_with("hello")
            publisher.mock.assert_called_once_with([1, 2, 3])

    async def test_stream_same_group_delivers_to_one_consumer(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="consumer-1"),
        )
        async def subscriber1(msg: Any) -> None: ...

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="consumer-2"),
        )
        async def subscriber2(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)

            # exactly one consumer of the group handles the message
            assert subscriber1.mock.call_args_list + subscriber2.mock.call_args_list == [
                call("hello")
            ]

    async def test_stream_different_groups_all_receive(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers-a", consumer="consumer-1"),
        )
        async def subscriber1(msg: Any) -> None: ...

        @broker.subscriber(
            stream=StreamSub(queue, group="workers-b", consumer="consumer-1"),
        )
        async def subscriber2(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)

            subscriber1.mock.assert_called_once_with("hello")
            subscriber2.mock.assert_called_once_with("hello")

    async def test_stream_without_group_always_receives(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub(queue, group="workers", consumer="consumer-1"),
        )
        async def grouped(msg: Any) -> None: ...

        @broker.subscriber(stream=queue)
        async def ungrouped(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)

            grouped.mock.assert_called_once_with("hello")
            ungrouped.mock.assert_called_once_with("hello")

    async def test_publish_to_none(self) -> None:
        broker = self.get_broker()

        async with self.patch_broker(broker) as br:
            with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
                await br.publish("hello")

    @pytest.mark.connected()
    async def test_broker_gets_patched_attrs_within_cm(self) -> None:
        await super().test_broker_gets_patched_attrs_within_cm(FakeProducer)

    @pytest.mark.connected()
    async def test_broker_with_real_doesnt_get_patched(self) -> None:
        await super().test_broker_with_real_doesnt_get_patched()

    @pytest.mark.connected()
    async def test_broker_with_real_patches_publishers_and_subscribers(
        self,
        queue: str,
    ) -> None:
        await super().test_broker_with_real_patches_publishers_and_subscribers(queue)

    async def test_publisher_without_destination(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2513."""
        broker = self.get_broker()

        # use two publishers to check that we don't have conflicts
        channel_publisher = broker.publisher(channel="")
        another_channel_publisher = broker.publisher(channel="")

        list_publisher = broker.publisher(list="")
        stream_publisher = broker.publisher(stream="")

        async with self.patch_broker(broker):
            await channel_publisher.publish(None, channel="new-key")
            channel_publisher.mock.assert_called_once()

            await another_channel_publisher.publish(None, channel="new-key")
            another_channel_publisher.mock.assert_called_once()

            await list_publisher.publish(None, list="new-key")
            list_publisher.mock.assert_called_once()

            await stream_publisher.publish(None, stream="new-key")
            stream_publisher.mock.assert_called_once()
