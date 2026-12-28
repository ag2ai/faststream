import asyncio
from typing import Any
from unittest.mock import MagicMock, patch

import anyio
import pytest

from faststream import Context
from faststream.redis import (
    ListSub,
    Pipeline,
    RedisResponse,
    StreamSub,
)
from tests.brokers.base.publish import BrokerPublishTestcase


class RedisPublishTestcase(BrokerPublishTestcase):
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

    @pytest.mark.parametrize(
        "last_id",
        (pytest.param(None, id="latest"), pytest.param("0-0", id="start")),
    )
    async def test_publisher_with_maxlen(
        self, queue: str, mock: MagicMock, event: asyncio.Event, last_id: str | None
    ) -> None:
        pub_broker = self.get_broker()

        source = queue if last_id is None else StreamSub(queue, last_id=last_id)
        stream = StreamSub(queue + "resp", maxlen=1, last_id=last_id)

        @pub_broker.subscriber(stream=source)
        @pub_broker.publisher(stream=stream)
        async def handler(msg: Any) -> Any:
            return msg

        @pub_broker.subscriber(stream=stream)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            client = await br.connect()
            with patch.object(client, "xadd", wraps=client.xadd) as xadd:
                await br.start()
                with anyio.fail_after(self.timeout):
                    await br.publish("hi", stream=queue)
                    await event.wait()

        mock.assert_called_once_with("hi")

        assert xadd.call_args.kwargs["maxlen"] == 1

    @pytest.mark.parametrize(
        "last_id",
        (pytest.param(None, id="latest"), pytest.param("0-0", id="start")),
    )
    async def test_response_with_maxlen(
        self, queue: str, mock: MagicMock, event: asyncio.Event, last_id: str | None
    ) -> None:
        pub_broker = self.get_broker()

        source = queue if last_id is None else StreamSub(queue, last_id=last_id)
        stream = (
            queue + "resp"
            if last_id is None
            else StreamSub(queue + "resp", last_id=last_id)
        )

        @pub_broker.subscriber(stream=source)
        @pub_broker.publisher(stream=stream)
        async def handler(msg: Any) -> RedisResponse:
            return RedisResponse(msg, maxlen=1)

        @pub_broker.subscriber(stream=stream)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            client = await br.connect()
            with patch.object(client, "xadd", wraps=client.xadd) as xadd:
                await br.start()
                with anyio.fail_after(self.timeout):
                    await br.publish("hi", stream=queue)
                    await event.wait()

        mock.assert_called_once_with("hi")

        assert xadd.call_args.kwargs["maxlen"] == 1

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


class RedisPipelinePublishTestcase(RedisPublishTestcase):
    @pytest.mark.parametrize(
        "type_queue",
        (
            pytest.param("channel", id="channel"),
            pytest.param("list", id="list"),
            pytest.param("stream", id="stream"),
        ),
    )
    async def test_publish_with_pipeline(
        self,
        event: asyncio.Event,
        type_queue: str,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)

        source: dict[str, Any] = {type_queue: queue}
        destination: dict[str, Any] = {type_queue: queue + "resp"}
        publisher = broker.publisher(**destination)

        @broker.subscriber(**source)
        async def m(msg: str, pipe: Pipeline) -> None:
            for _ in range(5):
                # publish 5 messages by publisher
                await publisher.publish(None, pipeline=pipe)

                # and 5 by broker
                await broker.publish(None, **destination, pipeline=pipe)

            mock2(len(await pipe.execute()))

        @broker.subscriber(**destination)
        async def resp(msg: str) -> None:
            mock(msg)
            if mock.call_count == 10:
                event.set()

        async with self.patch_broker(broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                await br.publish("", **source)
                await event.wait()

        mock2.assert_called_once_with(10)
        assert mock.call_count == 10

    async def test_publish_batch_with_pipeline(
        self,
        event: asyncio.Event,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(channel=queue)
        async def m(msg: str, pipe: Pipeline) -> None:
            await broker.publish_batch(*range(5), list=queue + "resp", pipeline=pipe)
            mock2(len(await pipe.execute()))

        @broker.subscriber(list=ListSub(queue + "resp", batch=True, max_records=5))
        async def resp(msgs: list[int]) -> None:
            mock(msgs)
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()

            with anyio.fail_after(self.timeout):
                await br.publish("", channel=queue)
                await event.wait()

        mock2.assert_called_once_with(1)
        mock.assert_called_once_with([0, 1, 2, 3, 4])
