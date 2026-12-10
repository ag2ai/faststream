import asyncio
from typing import Any
from unittest.mock import ANY, AsyncMock, MagicMock, call, patch

import anyio
import pytest
from dirty_equals import IsPartialDict
from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from faststream import AckPolicy, BaseMiddleware
from faststream.message import StreamMessage
from faststream.redis import (
    ListSub,
    PubSub,
    RedisMessage,
    RedisStreamMessage,
    StreamSub,
)
from tests.brokers.base.consume import BrokerRealConsumeTestcase
from tests.tools import spy_decorator

from .basic import RedisTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsume(RedisTestcaseConfig, BrokerRealConsumeTestcase):
    async def test_consume_native(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(queue)
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            result = await client.publish(queue, "hello")
            await asyncio.wait(
                (asyncio.create_task(event.wait()),),
                timeout=3,
            )
            assert result == 1, result

        mock.assert_called_once_with(b"hello")

    async def test_pattern_with_path(self, mock: MagicMock, event: asyncio.Event) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber("test.{name}")
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", "test.name")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with("hello")

    async def test_pattern_without_path(
        self, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(PubSub("test.*", pattern=True))
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", "test.name")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with("hello")

    @pytest.mark.flaky(reruns=3, reruns_delay=1)
    async def test_concurrent_consume_channel(
        self, queue: str, mock: MagicMock, event: asyncio.Event, event2: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(channel=PubSub(queue), max_workers=2)
        async def handler(msg: Any) -> None:
            mock()
            if event.is_set():
                event2.set()
            else:
                event.set()
            await asyncio.sleep(0.1)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            for i in range(5):
                await br.publish(i, queue)

            await asyncio.wait(
                (
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            assert event2.is_set()
            assert mock.call_count == 2, mock.call_count


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsumeList(RedisTestcaseConfig):
    async def test_consume_list(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(list=queue)
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", list=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with("hello")

    async def test_consume_list_native(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(list=queue)
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(client.rpush(queue, "hello")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with(b"hello")

    @pytest.mark.slow()
    async def test_consume_list_batch_with_one(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            list=ListSub(queue, batch=True, polling_interval=0.01),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hi", list=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            mock.assert_called_once_with(["hi"])

    @pytest.mark.slow()
    async def test_consume_list_batch_headers(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            list=ListSub(queue, batch=True, polling_interval=0.01),
        )
        def subscriber(m: Any, msg: RedisMessage) -> None:
            check = all(
                (
                    msg.headers,
                    msg.headers["correlation_id"]
                    == msg.batch_headers[0]["correlation_id"],
                    msg.headers.get("custom") == "1",
                ),
            )
            mock(check)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(
                        br.publish("", list=queue, headers={"custom": "1"}),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            mock.assert_called_once_with(True)

    @pytest.mark.slow()
    async def test_consume_list_batch(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=1)

        @consume_broker.subscriber(
            list=ListSub(queue, batch=True, polling_interval=0.01),
        )
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await br.publish_batch(1, "hi", list=queue)

            result, _ = await asyncio.wait(
                (asyncio.create_task(msgs_queue.get()),),
                timeout=3,
            )

            assert [{1, "hi"}] == [set(r.result()) for r in result]

    @pytest.mark.slow()
    async def test_consume_list_batch_complex(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        class Data(BaseModel):
            m: str

            def __hash__(self) -> Any:
                return hash(self.m)

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=1)

        @consume_broker.subscriber(
            list=ListSub(queue, batch=True, polling_interval=0.01),
        )
        async def handler(msg: list[Data]) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await br.publish_batch(Data(m="hi"), Data(m="again"), list=queue)

            result, _ = await asyncio.wait(
                (asyncio.create_task(msgs_queue.get()),),
                timeout=3,
            )

        assert [{Data(m="hi"), Data(m="again")}] == [set(r.result()) for r in result]

    @pytest.mark.slow()
    async def test_consume_list_batch_native(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker()

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=1)

        @consume_broker.subscriber(
            list=ListSub(queue, batch=True, polling_interval=0.01),
        )
        async def handler(msg: Any) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            await client.rpush(queue, 1, "hi")

            result, _ = await asyncio.wait(
                (asyncio.create_task(msgs_queue.get()),),
                timeout=3,
            )

        assert [{1, "hi"}] == [set(r.result()) for r in result]

    @pytest.mark.parametrize(
        "batch",
        (pytest.param(False, id="single"), pytest.param(True, id="batch")),
    )
    async def test_get_one(
        self,
        queue: str,
        batch: bool,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(list=ListSub(queue, batch=batch))

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await br.publish("test_message", list=queue)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == (
                ["test_message"] if batch else "test_message"
            )

    async def test_get_one_timeout(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(list=queue)

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_get_one_preserves_empty_message(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(list=queue)

        async with self.patch_broker(broker) as br:
            await br.start()

            client = await br.connect()
            await client.rpush(queue, b"", b"payload")

            received: list[bytes] = []
            for _ in range(2):
                message = await subscriber.get_one(timeout=1)
                assert message is not None
                received.append(message.body)

            assert received == [b"", b"payload"]
            assert await client.llen(queue) == 0

    async def test_concurrent_consume_list(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(list=ListSub(queue), max_workers=2)
        async def handler(msg: Any) -> None:
            mock()
            if event.is_set():
                event2.set()
            else:
                event.set()
            await asyncio.sleep(0.1)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            for i in range(5):
                await br.publish(i, list=queue)

            await asyncio.wait(
                (
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        assert event2.is_set()
        # The third message is popped while both workers are busy and must not be lost on stop
        assert mock.call_count == 3, mock.call_count

    @pytest.mark.parametrize(
        "batch",
        (pytest.param(False, id="single"), pytest.param(True, id="batch")),
    )
    async def test_iterator(
        self,
        queue: str,
        batch: bool,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(list=ListSub(queue, batch=batch))

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, list=queue)

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                expected = expected_messages[index_message]
                assert result_message == ([expected] if batch else expected)

                index_message += 1
                if index_message >= len(expected_messages):
                    break

    async def test_iterator_preserves_empty_message(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(list=queue)

        async with self.patch_broker(broker) as br:
            await br.start()

            client = await br.connect()
            await client.rpush(queue, b"", b"payload")

            received: list[bytes] = []
            with anyio.fail_after(3):
                async for message in subscriber:
                    received.append(message.body)
                    if len(received) == 2:
                        break

            assert received == [b"", b"payload"]
            assert await client.llen(queue) == 0


@pytest.mark.connected()
@pytest.mark.redis()
@pytest.mark.asyncio()
class TestConsumeStream(RedisTestcaseConfig):
    async def test_consume_group_creates_stream_by_default(self, queue: str) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
        )
        async def handler(msg: RedisMessage) -> None: ...

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            client = await br.connect()
            assert await client.exists(queue)

    async def test_consume_group_with_no_ack_skips_pel(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue, no_ack=True),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await br.publish({"data": "hello"}, stream=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

            client = await br.connect()
            # XREADGROUP NOACK delivers the entry without ever putting it in the PEL
            assert await client.xpending(queue, "group") == IsPartialDict(  # type: ignore[no-untyped-call]
                pending=0,
            )

        mock.assert_called_once_with({"data": "hello"})

    async def test_consume_group_without_declare_requires_stream(
        self, queue: str
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(
                queue,
                group="group",
                consumer=queue,
                declare=False,
            ),
        )
        async def handler(msg: RedisMessage) -> None: ...

        async with self.patch_broker(consume_broker) as br:
            with pytest.raises(ResponseError, match="key to exist"):
                await br.start()
            client = await br.connect()
            assert not await client.exists(queue)

    @pytest.mark.slow()
    async def test_consume_stream(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(stream=StreamSub(queue, polling_interval=10))
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", stream=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with("hello")

    @pytest.mark.slow()
    async def test_consume_stream_with_big_interval(
        self,
        event: asyncio.Event,
        mock: MagicMock,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(stream=StreamSub(queue, polling_interval=100000))
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", stream=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with("hello")

    @pytest.mark.slow()
    async def test_consume_stream_native(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(stream=StreamSub(queue, polling_interval=10))
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(
                        client.xadd(queue, {"message": "hello"}),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with({"message": "hello"})

    @pytest.mark.slow()
    @pytest.mark.flaky(reruns=3, reruns_delay=1)
    async def test_consume_stream_batch(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, polling_interval=10, batch=True),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", stream=queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with(["hello"])

    @pytest.mark.slow()
    async def test_consume_stream_batch_headers(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, polling_interval=10, batch=True),
        )
        def subscriber(m: Any, msg: RedisMessage) -> None:
            check = all(
                (
                    msg.headers,
                    msg.headers["correlation_id"]
                    == msg.batch_headers[0]["correlation_id"],
                    msg.headers.get("custom") == "1",
                ),
            )
            mock(check)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(
                        br.publish("", stream=queue, headers={"custom": "1"}),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            mock.assert_called_once_with(True)

    @pytest.mark.slow()
    async def test_consume_stream_batch_complex(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        class Data(BaseModel):
            m: str

        msgs_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=1)

        @consume_broker.subscriber(
            stream=StreamSub(queue, polling_interval=10, batch=True),
        )
        async def handler(msg: list[Data]) -> None:
            await msgs_queue.put(msg)

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await br.publish(Data(m="hi"), stream=queue)

            result, _ = await asyncio.wait(
                (asyncio.create_task(msgs_queue.get()),),
                timeout=3,
            )

        assert next(iter(result)).result() == [Data(m="hi")]

    @pytest.mark.slow()
    async def test_consume_stream_batch_native(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, polling_interval=10, batch=True),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            client = await br.connect()
            await asyncio.wait(
                (
                    asyncio.create_task(
                        client.xadd(queue, {"message": "hello"}),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        mock.assert_called_once_with([{"message": "hello"}])

    async def test_consume_group(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker()

        subscriber = consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
        )

        @subscriber
        async def handler(msg: RedisMessage) -> None: ...

        assert subscriber.last_id == ">"

    async def test_consume_group_with_last_id(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker()

        subscriber = consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue, last_id="0"),
        )

        @subscriber
        async def handler(msg: RedisMessage) -> None: ...

        assert subscriber.last_id == "0"

    async def test_consume_group_from_beginning(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue, last_id="0"),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.publish({"data": "before-group"}, stream=queue)
            await br.start()
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with({"data": "before-group"})

    async def test_consume_existing_group_from_last_id(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue, last_id="0"),
        )
        async def handler(msg: Any) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.publish({"data": "pending"}, stream=queue)
            client = br._connection
            assert client is not None
            await client.xgroup_create(queue, "group", id="0")
            await client.xreadgroup("group", queue, {queue: ">"})

            await br.start()
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with({"data": "pending"})

    async def test_consume_nack(self, queue: str, event: asyncio.Event) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
        )
        async def handler(msg: RedisMessage) -> None:
            event.set()
            await msg.nack()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Redis, "xack", spy_decorator(Redis.xack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", stream=queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )

                assert not m.mock.called

        assert event.is_set()

    async def test_consume_ack(self, queue: str, event: asyncio.Event) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
        )
        async def handler(msg: RedisMessage) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Redis, "xack", spy_decorator(Redis.xack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", stream=queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )

                m.mock.assert_called_once()

        assert event.is_set()

    async def test_consume_ack_first_on_middleware_error(
        self, queue: str, event: asyncio.Event
    ) -> None:
        class FailingMiddleware(BaseMiddleware):
            async def on_receive(self) -> None:
                raise ValueError

        consume_broker = self.get_broker()
        consume_broker.add_middleware(FailingMiddleware)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
            ack_policy=AckPolicy.ACK_FIRST,
        )
        async def handler(msg: RedisMessage) -> None: ...

        with patch.object(StreamMessage, "ack", spy_decorator(StreamMessage.ack)) as ack:
            ack.mock.side_effect = lambda *_, **__: event.set()

            async with self.patch_broker(consume_broker) as br:
                await br.start()
                await br.publish("hello", stream=queue)
                await asyncio.wait_for(event.wait(), timeout=self.timeout)

        ack.mock.assert_awaited_once()

    async def test_consume_ack_with_deprecated_args(
        self,
        queue: str,
        event: asyncio.Event,
        mock: MagicMock,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)
        legacy_client = MagicMock(xack=AsyncMock())

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
            ack_policy=AckPolicy.MANUAL,
        )
        async def handler(msg: RedisStreamMessage) -> None:
            with pytest.warns(
                DeprecationWarning, match=r"will be removed in 1\.0\.0"
            ) as warnings:
                await msg.ack(legacy_client, "legacy-group")
            mock(len(warnings))
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await br.publish("hello", stream=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        mock.assert_called_once_with(1)
        legacy_client.xack.assert_awaited_once_with(queue, "legacy-group", ANY)

    @pytest.mark.flaky(reruns=3, reruns_delay=1)
    async def test_consume_and_delete_acked(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
        )
        async def handler(msg: RedisStreamMessage) -> None:
            event.set()
            await msg.delete()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Redis, "xdel", spy_decorator(Redis.xdel)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", stream=queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )

                m.mock.assert_called_once()

            client = await br.connect()
            queue_len = await client.xlen(queue)
            assert queue_len == 0, (
                f"Redis stream must be empty here, found {queue_len} messages"
            )

    async def test_consume_and_delete_nacked(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="group", consumer=queue),
            ack_policy=AckPolicy.MANUAL,
        )
        async def handler(msg: RedisStreamMessage) -> None:
            mock(committed=msg.committed)
            await msg.delete()
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Redis, "xdel", spy_decorator(Redis.xdel)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", stream=queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )

                m.mock.assert_called_once()

            mock.assert_called_once_with(committed=None)
            client = await br.connect()
            queue_len = await client.xlen(queue)
            assert queue_len == 0, (
                f"Redis stream must be empty here, found {queue_len} messages"
            )

    @pytest.mark.parametrize(
        "batch",
        (pytest.param(False, id="single"), pytest.param(True, id="batch")),
    )
    async def test_get_one(
        self,
        queue: str,
        batch: bool,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(stream=StreamSub(queue, batch=batch))

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=3)

            async def publish() -> None:
                await asyncio.sleep(0.1)
                await br.publish("test_message", stream=queue)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == (
                ["test_message"] if batch else "test_message"
            )

    async def test_get_one_timeout(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(stream=queue)

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    @pytest.mark.parametrize("no_ack", (False, True))
    async def test_get_one_respects_no_ack(
        self,
        queue: str,
        no_ack: bool,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group=queue, consumer="reader", no_ack=no_ack),
        )

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("hello", stream=queue)

            message = await sub.get_one(timeout=3)

            assert message is not None
            assert await message.decode() == "hello"

            client = await br.connect()
            pending = await client.xpending(queue, queue)  # type: ignore[no-untyped-call]
            assert pending["pending"] == (0 if no_ack else 1)

    async def test_concurrent_consume_stream(
        self,
        queue: str,
    ) -> None:
        consume_broker = self.get_broker()
        workers = 2
        message_count = 5
        active = peak = 0
        received: list[int] = []
        workers_started = asyncio.Event()
        release_workers = asyncio.Event()
        all_processed = asyncio.Event()

        @consume_broker.subscriber(stream=StreamSub(queue), max_workers=workers)
        async def handler(msg: int) -> None:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            if active == workers:
                workers_started.set()

            await release_workers.wait()
            active -= 1
            received.append(msg)
            if len(received) == message_count:
                all_processed.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            try:
                for i in range(message_count):
                    await br.publish(i, stream=queue)
                await asyncio.wait_for(workers_started.wait(), self.timeout)
            finally:
                release_workers.set()

            await asyncio.wait_for(all_processed.wait(), self.timeout)

        assert (peak, sorted(received)) == (workers, list(range(message_count)))

    @pytest.mark.parametrize(
        "batch",
        (pytest.param(False, id="single"), pytest.param(True, id="batch")),
    )
    async def test_iterator(
        self,
        queue: str,
        mock: MagicMock,
        batch: bool,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(stream=StreamSub(queue, batch=batch))

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                await asyncio.sleep(0.1)
                for msg in expected_messages:
                    await br.publish(msg, stream=queue)

            async def consume() -> None:
                index_message = 0
                async for msg in subscriber:
                    result_message = await msg.decode()

                    mock(result_message)

                    index_message += 1
                    if index_message >= len(expected_messages):
                        break

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish_test_message()),
                ),
                timeout=self.timeout,
            )

            calls = [call([msg] if batch else msg) for msg in expected_messages]
            mock.assert_has_calls(calls=calls)

    @pytest.mark.parametrize("no_ack", (False, True))
    async def test_iterator_respects_no_ack(
        self,
        queue: str,
        no_ack: bool,
    ) -> None:
        broker = self.get_broker()
        sub = broker.subscriber(
            stream=StreamSub(queue, group=queue, consumer="reader", no_ack=no_ack),
        )

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("hello", stream=queue)

            with anyio.fail_after(3):
                message = await anext(aiter(sub))

            assert await message.decode() == "hello"

            client = await br.connect()
            pending = await client.xpending(queue, queue)  # type: ignore[no-untyped-call]
            assert pending["pending"] == (0 if no_ack else 1)

    async def test_get_one_group_cursor_advances(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="test_group", consumer="test_consumer")
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            await br.publish("first", stream=queue)
            await br.publish("second", stream=queue)

            msg1 = await subscriber.get_one(timeout=3)
            msg2 = await subscriber.get_one(timeout=3)

            assert msg1 is not None
            assert msg2 is not None
            assert await msg1.decode() == "first"
            assert await msg2.decode() == "second"

    async def test_iterator_group_cursor_advances(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(
            stream=StreamSub(queue, group="test_group", consumer="test_consumer")
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            await br.publish("first", stream=queue)
            await br.publish("second", stream=queue)

            results = []
            async for msg in subscriber:
                results.append(await msg.decode())
                if len(results) >= 2:
                    break

            assert results == ["first", "second"]

    @pytest.mark.slow()
    async def test_consume_stream_group_deleted(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Subscriber stops the app when the consumer group is deleted (NOGROUP)."""
        # The global conftest disables the task supervisor; this test is about
        # not entering its restart loop, so turn it back on.
        monkeypatch.setenv("FASTSTREAM_SUPERVISOR_DISABLED", "0")

        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            stream=StreamSub(queue, group="test_group", consumer="consumer1"),
        )
        async def handler(msg: RedisMessage) -> None:
            mock(msg)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            fake_app = MagicMock()
            br.context.set_global("app", fake_app)

            await br.start()

            # Publish a message so the subscriber reads and starts consuming
            await br.publish("hello", stream=queue)
            await asyncio.wait_for(event.wait(), timeout=3)
            assert mock.call_count >= 1

            client = await br.connect()
            # Delete the stream — this removes the consumer group too
            await client.delete(queue)

            # Give the subscriber time to try reading and hit NOGROUP
            await asyncio.sleep(0.5)

            # Publish another message — subscriber should NOT receive it
            # because it already stopped due to NOGROUP
            event.clear()
            await br.publish("world", stream=queue)
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(event.wait(), timeout=1)

            # Stopped instead of restarting in a hot loop, and asked the app to exit
            assert not br.subscribers[0].running
            fake_app.exit.assert_called_once()
