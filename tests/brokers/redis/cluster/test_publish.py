import asyncio
from typing import Any
from unittest.mock import MagicMock, patch

import anyio
import pytest

from faststream import Context
from faststream.redis import (
    BinaryMessageFormatV1,
    ListSub,
    RedisResponse,
    StreamSub,
)
from tests.brokers.base.publish import BrokerPublishTestcase
from tests.tools import spy_decorator

from .basic import RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestPublish(RedisClusterTestcaseConfig, BrokerPublishTestcase):
    timeout = 10.0

    async def test_list_publisher(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker()

        @pub_broker.subscriber(list=queue)
        @pub_broker.publisher(list=queue + "resp")
        async def m(msg: Any) -> str:
            return ""

        @pub_broker.subscriber(list=queue + "resp")
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                await br.publish("", list=queue)
                await event.wait()

        mock.assert_called_once_with("")

    async def test_list_publish_batch(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker()

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=2)

        @pub_broker.subscriber(list=queue)
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await br.publish_batch(1, "hi", list=queue)

            assert await asyncio.wait_for(msgs_queue.get(), self.timeout) == 1
            assert await asyncio.wait_for(msgs_queue.get(), self.timeout) == "hi"

    async def test_batch_list_publisher(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker()

        batch_list = ListSub(queue + "resp", batch=True)

        @pub_broker.subscriber(list=queue)
        @pub_broker.publisher(list=batch_list)
        async def m(msg: Any) -> Any:
            return 1, 2, 3

        @pub_broker.subscriber(list=batch_list)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                await br.publish("", list=queue)
                await event.wait()

        mock.assert_called_once_with([1, 2, 3])

    async def test_publisher_with_maxlen(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker()

        stream = StreamSub(queue + "resp", maxlen=1, last_id="0-0")

        @pub_broker.subscriber(stream=StreamSub(queue, last_id="0-0"))
        @pub_broker.publisher(stream=stream)
        async def handler(msg: Any) -> Any:
            return msg

        @pub_broker.subscriber(stream=stream)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            client_cls = type(await br.connect())
            with patch.object(client_cls, "xadd", spy_decorator(client_cls.xadd)) as m:
                await br.start()
                with anyio.fail_after(self.timeout):
                    await br.publish("hi", stream=queue)
                    await event.wait()

        mock.assert_called_once_with("hi")

        assert m.mock.call_args_list[-1].kwargs["maxlen"] == 1

    async def test_response(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        @pub_broker.subscriber(list=queue)
        @pub_broker.publisher(list=queue + "resp")
        async def m() -> RedisResponse:
            return RedisResponse(1, correlation_id="1")

        @pub_broker.subscriber(list=queue + "resp")
        async def resp(msg: Any = Context("message")) -> None:
            mock(
                body=msg.body,
                correlation_id=msg.correlation_id,
            )
            event.set()

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                await br.publish("", list=queue)
                await event.wait()

        mock.assert_called_once_with(
            body=b"1",
            correlation_id="1",
        )

    async def test_response_for_rpc(self, queue: str) -> None:
        pub_broker = self.get_broker()

        @pub_broker.subscriber(queue)
        async def handle(msg: Any) -> RedisResponse:
            return RedisResponse("Hi!", correlation_id="1")

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            response = await asyncio.wait_for(
                br.request("", queue),
                timeout=self.timeout,
            )

            assert await response.decode() == "Hi!", response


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
