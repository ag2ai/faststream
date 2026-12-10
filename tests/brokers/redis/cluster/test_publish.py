import asyncio
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

from faststream import Context
from faststream.redis import (
    BinaryMessageFormatV1,
    ListSub,
    RedisClusterBroker,
    RedisResponse,
    StreamSub,
)
from tests.brokers.base.publish import BrokerPublishTestcase
from tests.tools import spy_decorator

from .basic import RedisClusterTestcaseConfig, assert_tasks_completed

if TYPE_CHECKING:
    from redis.asyncio.client import Pipeline


@pytest.mark.connected()
@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestPublish(RedisClusterTestcaseConfig, BrokerPublishTestcase):
    timeout = 10.0

    @pytest.mark.slow()
    async def test_multiple_publishers(self, queue: str, mock: MagicMock) -> None:
        await super().test_multiple_publishers(queue, mock)

    @pytest.mark.slow()
    async def test_reusable_publishers(self, queue: str, mock: MagicMock) -> None:
        await super().test_reusable_publishers(queue, mock)

    @pytest.mark.slow()
    async def test_reply_to(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        await super().test_reply_to(queue, mock, event)

    @pytest.mark.slow()
    async def test_no_reply(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        await super().test_no_reply(queue, mock, event)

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

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", list=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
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

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", list=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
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
                done_tasks, pending_tasks = await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hi", stream=queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=self.timeout,
                )
                await assert_tasks_completed(done_tasks, pending_tasks)

        assert event.is_set()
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

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", list=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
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


@pytest.mark.redis_cluster()
@pytest.mark.asyncio()
class TestPipelineWarnings(RedisClusterTestcaseConfig):
    async def assert_publishes_immediately(
        self, broker: RedisClusterBroker, queue: str, pipeline: "Pipeline[bytes] | None"
    ) -> None:
        with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
            assert await broker.publish("first", list=queue, pipeline=pipeline) == 1
        with pytest.warns(RuntimeWarning, match="Pipeline is not supported"):
            assert (
                await broker.publish_batch(
                    "second", "third", list=queue, pipeline=pipeline
                )
                == 3
            )

        client = await broker.connect()
        payloads = await client.lrange(queue, 0, -1)
        assert [BinaryMessageFormatV1.parse(payload)[0] for payload in payloads] == [
            b"first",
            b"second",
            b"third",
        ]

    @pytest.mark.connected()
    async def test_explicit_none_pipeline_warns(self, queue: str) -> None:
        async with self.get_broker() as broker:
            await self.assert_publishes_immediately(broker, queue, None)

    @pytest.mark.connected()
    async def test_pipeline_is_ignored(self, queue: str) -> None:
        async with self.get_broker() as broker:
            client = await broker.connect()
            async with client.pipeline() as pipeline:
                await self.assert_publishes_immediately(broker, queue, pipeline)
