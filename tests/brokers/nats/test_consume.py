import asyncio
import gc
import warnings
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import anyio
import pytest
from dirty_equals import IsPartialDict, IsStr
from nats.aio.msg import Msg

from faststream import AckPolicy
from faststream.exceptions import AckMessage
from faststream.nats import (
    ConsumerConfig,
    JStream,
    NatsBroker,
    PriorityPolicy,
    PubAck,
    PullSub,
)
from faststream.nats.annotations import NatsMessage
from faststream.nats.message import NatsMessage as StreamMessage
from faststream.nats.subscriber.usecases import ConcurrentPullStreamSubscriber
from tests.brokers.base.consume import BrokerRealConsumeTestcase
from tests.tools import spy_decorator

from .basic import NatsTestcaseConfig


@pytest.mark.nats()
def test_concurrent_subscriber_opens_no_stream_before_start(queue: str) -> None:
    # Earlier tests on this worker may leave their own garbage to collect
    gc.collect()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        NatsBroker().subscriber(queue, max_workers=2)
        gc.collect()

    assert [str(w.message) for w in caught if "MemoryObject" in str(w.message)] == []


@pytest.mark.connected()
@pytest.mark.nats()
class TestConsume(NatsTestcaseConfig, BrokerRealConsumeTestcase):
    async def test_concurrent_subscriber_closes_its_queue_on_stop(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue, max_workers=2)
        subscriber = broker.subscriber(*args, **kwargs)

        async with self.patch_broker(broker) as br:
            await br.start()

        with pytest.raises(anyio.ClosedResourceError):
            subscriber.consume_dispatcher.receive_stream.receive_nowait()

    async def test_concurrent_subscriber(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue, max_workers=2)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: Any) -> None:
            mock()

            if event.is_set():
                event2.set()
            else:
                event.set()

            await asyncio.sleep(1.0)

        async with self.patch_broker(broker) as br:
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

    @pytest.mark.parametrize(
        ("fetch_timeout", "publish_interval"),
        ((0.05, 0.0), (0.05, 0.002), (None, 0.002)),
    )
    async def test_concurrent_pull_respects_worker_capacity(
        self,
        queue: str,
        stream: JStream,
        event: asyncio.Event,
        event2: asyncio.Event,
        fetch_timeout: float | None,
        publish_interval: float,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        broker = self.get_broker()
        release_handlers = asyncio.Event()

        subscriber = broker.subscriber(
            queue,
            durable=queue,
            stream=stream,
            pull_sub=PullSub(batch_size=2, timeout=fetch_timeout),
            max_workers=2,
        )
        assert isinstance(subscriber, ConcurrentPullStreamSubscriber)

        @subscriber
        async def handler(msg: str) -> None:
            if event.is_set():
                event2.set()
            else:
                event.set()
            await release_handlers.wait()

        async with self.patch_broker(broker) as br:
            await br.start()

            try:
                if publish_interval:
                    if fetch_timeout is not None:
                        # Let a pull expire before messages arrive (see issue #2563).
                        await asyncio.sleep(fetch_timeout * 1.1)
                    for i in range(4):
                        await br.publish(i, queue)
                        await asyncio.sleep(publish_interval)
                else:
                    await asyncio.gather(*(br.publish(i, queue) for i in range(4)))
                await asyncio.wait_for(
                    asyncio.gather(event.wait(), event2.wait()),
                    timeout=3,
                )

                assert subscriber.subscription
                max_ack_pending = 0

                for _ in range(20):
                    consumer_info = await subscriber.subscription.consumer_info()
                    max_ack_pending = max(
                        max_ack_pending,
                        consumer_info.num_ack_pending or 0,
                    )
                    await asyncio.sleep(0.05)

                assert max_ack_pending == 2

            finally:
                release_handlers.set()

    async def test_consume_js(
        self, queue: str, stream: JStream, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue, stream=stream)

        @consume_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        def subscriber(m: Any) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            result = await br.publish("hello", queue, stream=stream.name)

            await asyncio.wait(
                (asyncio.create_task(event.wait()),),
                timeout=3,
            )

            assert isinstance(result, PubAck), result
        assert event.is_set()

    async def test_consume_with_filter(  # type: ignore[override]
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            config=ConsumerConfig(filter_subjects=[f"{queue}.a"]),
            stream=JStream(queue, subjects=[f"{queue}.*"]),
        )
        def subscriber(m: Any) -> None:
            mock(m)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish(2, f"{queue}.a")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_once_with(2)

    async def test_consume_pull(
        self, queue: str, stream: JStream, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1),
        )
        def subscriber(m: Any) -> None:
            mock(m)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            mock.assert_called_once_with("hello")

    async def test_consume_batch(
        self, queue: str, stream: JStream, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        @consume_broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )
        def subscriber(m: Any) -> None:
            mock(m)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish(b"hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

            assert event.is_set()
            mock.assert_called_once_with([b"hello"])

    async def test_core_consume_no_ack(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(
            queue,
            ack_policy=AckPolicy.MANUAL,
        )

        @consume_broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(msg: NatsMessage) -> None:
            mock(msg.raw_message._ackd)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            # Check, that Core Subscriber doesn't call Acknowledgement automatically
            with patch.object(
                StreamMessage,
                "ack",
                spy_decorator(StreamMessage.ack),
            ) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                assert not m.mock.called

        assert event.is_set()
        mock.assert_called_once_with(True)  # True was set by parser

    async def test_consume_ack(
        self, queue: str, stream: JStream, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, stream=stream)
        async def handler(msg: NatsMessage) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "ack", spy_decorator(Msg.ack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_called_once()

        assert event.is_set()

    async def test_consume_ack_manual(
        self, queue: str, stream: JStream, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, stream=stream)
        async def handler(msg: NatsMessage) -> None:
            await msg.ack()
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "ack", spy_decorator(Msg.ack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_called_once()

        assert event.is_set()

    async def test_consume_ack_sync_manual(
        self,
        queue: str,
        event: asyncio.Event,
        stream: JStream,
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, stream=stream)
        async def handler(msg: NatsMessage) -> None:
            await msg.ack_sync()
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "ack_sync", spy_decorator(Msg.ack_sync)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_called_once()

        assert event.is_set()

    async def test_consume_ack_raise(
        self, queue: str, stream: JStream, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, stream=stream)
        async def handler(msg: NatsMessage) -> None:
            event.set()
            raise AckMessage

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "ack", spy_decorator(Msg.ack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_called_once()

        assert event.is_set()

    async def test_nack(self, queue: str, stream: JStream, event: asyncio.Event) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, stream=stream)
        async def handler(msg: NatsMessage) -> None:
            await msg.nack()
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "nak", spy_decorator(Msg.nak)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_called_once()

        assert event.is_set()

    async def test_consume_no_ack(
        self, queue: str, stream: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            queue,
            stream=stream,
            ack_policy=AckPolicy.MANUAL,
        )
        async def handler(msg: NatsMessage) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            with patch.object(Msg, "ack", spy_decorator(Msg.ack)) as m:
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=3,
                )
                m.mock.assert_not_called()

            assert event.is_set()

    async def test_consume_batch_headers(
        self, queue: str, stream: JStream, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )
        def subscriber(m: Any, msg: NatsMessage) -> None:
            check = all(
                (
                    msg.headers,
                    [msg.headers] == msg.batch_headers,
                    msg.headers.get("custom") == "1",
                ),
            )
            mock(check)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue, headers={"custom": "1"})),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_once_with(True)

    @pytest.mark.asyncio()
    async def test_consume_kv(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, kv_watch=queue + "1")
        async def handler(m: Any) -> None:
            mock(m)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            bucket = await br.key_value(queue + "1")

            await asyncio.wait(
                (
                    asyncio.create_task(
                        bucket.put(
                            queue,
                            b"world",
                        ),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_with(b"world")

    @pytest.mark.asyncio()
    async def test_consume_os(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(apply_types=True)

        @consume_broker.subscriber(queue, obj_watch=True)
        async def handler(filename: str) -> None:
            event.set()
            mock(filename)

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            bucket = await br.object_storage(queue)

            await asyncio.wait(
                (
                    asyncio.create_task(
                        bucket.put(
                            "hello",
                            b"world",
                        ),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_once_with("hello")

    async def test_get_one_js(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, stream=stream)

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await br.publish("test_message", queue, stream=stream.name)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == "test_message"

    async def test_get_one_timeout_js(
        self,
        queue: str,
        stream: JStream,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, stream=stream)

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_get_one_pull(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await br.publish("test_message", queue)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == "test_message"

    async def test_get_one_pull_timeout(
        self,
        queue: str,
        stream: JStream,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_get_one_batch(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await br.publish("test_message", queue)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == ["test_message"]

    async def test_get_one_batch_timeout(
        self,
        queue: str,
        stream: JStream,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_get_one_with_filter(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            config=ConsumerConfig(filter_subjects=[f"{queue}.a"]),
            stream=JStream(queue, subjects=[f"{queue}.*"]),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await br.publish("test_message", f"{queue}.a")

            await asyncio.wait(
                (
                    asyncio.create_task(publish()),
                    asyncio.create_task(consume()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == "test_message"

    async def test_get_one_kv(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, kv_watch=queue + "1")

        async with self.patch_broker(broker) as br:
            await br.start()
            bucket = await br.key_value(queue + "1")

            message = None

            async def consume() -> None:
                nonlocal message
                message = await subscriber.get_one(timeout=5)

            async def publish() -> None:
                await bucket.put(queue, b"test_message")

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            assert message is not None
            assert await message.decode() == b"test_message"

    async def test_get_one_kv_timeout(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, kv_watch=queue + "1")

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_get_one_os(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, obj_watch=True)

        async with self.patch_broker(broker) as br:
            await br.start()
            bucket = await br.object_storage(queue)

            new_object_id: Any = None

            async def consume() -> None:
                nonlocal new_object_id
                new_object_event = await subscriber.get_one(timeout=5)
                assert new_object_event
                new_object_id = await new_object_event.decode()

            async def publish() -> None:
                await bucket.put(queue, b"test_message")

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=10,
            )

            new_object = await bucket.get(new_object_id)
            assert new_object.data == b"test_message"

    async def test_get_one_os_timeout(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, obj_watch=True)

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    async def test_iterator_js(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, stream=stream)

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, queue)

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                assert result_message == expected_messages[index_message]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

    async def test_iterator_pull(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, queue)

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                assert result_message == expected_messages[index_message]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

    async def test_iterator_batch(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, queue)

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                assert result_message == [expected_messages[index_message]]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

    async def test_iterator_with_filter(
        self,
        queue: str,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(
            config=ConsumerConfig(filter_subjects=[f"{queue}.a"]),
            stream=JStream(queue, subjects=[f"{queue}.*"]),
        )

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, f"{queue}.a")

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                assert result_message == expected_messages[index_message]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

    async def test_iterator_kv(
        self,
        queue: str,
    ) -> None:
        expected_messages = (b"test_message_1", b"test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, kv_watch=queue + "1")

        async with self.patch_broker(broker) as br:
            await br.start()
            bucket = await br.key_value(queue + "1")

            async def publish_test_message() -> None:
                await bucket.put(queue, expected_messages[0])

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for msg in subscriber:
                result_message = await msg.decode()

                assert result_message == expected_messages[index_message]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

                await bucket.put(queue, expected_messages[index_message])

    async def test_iterator_os(
        self,
        queue: str,
    ) -> None:
        expected_messages = (b"test_message_1", b"test_message_2")

        broker = self.get_broker(apply_types=True)
        subscriber = broker.subscriber(queue, obj_watch=True)

        async with self.patch_broker(broker) as br:
            await br.start()
            bucket = await br.object_storage(queue)

            async def publish_test_message() -> None:
                await bucket.put(queue, expected_messages[0])

            _ = await asyncio.create_task(publish_test_message())

            index_message = 0
            async for new_object_event in subscriber:
                new_object_id: Any = await new_object_event.decode()
                new_object = await bucket.get(new_object_id)

                assert new_object.data == expected_messages[index_message]

                index_message += 1
                if index_message >= len(expected_messages):
                    break

                await bucket.put(queue, expected_messages[index_message])

    async def test_consume_pause_by_api(self, queue: str, stream: JStream) -> None:
        consumer_name = "PAUSEAPI"
        broker = self.get_broker()
        pause_until = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        @broker.subscriber(queue, stream=stream, name=consumer_name)
        async def handler() -> None:
            pass

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            pause_resp = await stream_context.pause_consumer(
                stream.name, consumer_name, pause_until
            )

            assert pause_resp.paused is True

            resume_resp = await stream_context.resume_consumer(stream.name, consumer_name)

            assert resume_resp.paused is False

    async def test_consume_pause_by_init_params(
        self, queue: str, stream: JStream
    ) -> None:
        consumer_name = "PAUSEINIT"
        broker = self.get_broker()
        pause_until = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        @broker.subscriber(
            queue, stream=stream, name=consumer_name, pause_until=pause_until
        )
        async def handler() -> None:
            pass

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            consumer = await stream_context.consumer_info(stream.name, consumer_name)

            assert consumer.paused is True

            resume_resp = await stream_context.resume_consumer(stream.name, consumer_name)

            assert resume_resp.paused is False

    async def test_kv_limit_marker_ttl_watcher_observes_expiry(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        async with self.patch_broker(broker) as br:
            await br.start()
            bucket = await br.key_value(queue + "1", limit_marker_ttl=3.0)
            await bucket.create(queue, b"test_message", msg_ttl=1.0)
            watcher = await bucket.watch(queue, include_history=True)

            entry = await watcher.updates(timeout=3.0)  # type: ignore[no-untyped-call]
            assert entry.key == queue
            assert entry.operation is None

            none_entry = await watcher.updates(timeout=3.0)  # type: ignore[no-untyped-call]
            assert none_entry is None

            await asyncio.sleep(1.5)

            expiry_entry = await watcher.updates(timeout=5.0)  # type: ignore[no-untyped-call]
            assert expiry_entry.key == queue
            assert expiry_entry.operation == "PURGE"

    async def test_stream_sub_delete_marker_ttl(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, allow_msg_ttl=True, subject_delete_marker_ttl=4.0)
        subscriber = broker.subscriber(queue, stream=stream)
        async with self.patch_broker(broker):
            await broker.start()
            await broker.publish("test_message", queue, msg_ttl=1.0, stream=stream.name)
            message = await subscriber.get_one(timeout=5)

            await asyncio.sleep(2)

            message = await subscriber.get_one(timeout=5)
            assert message
            assert message.headers == IsPartialDict({"Nats-Marker-Reason": "MaxAge"})

            await asyncio.sleep(4)

            message = await subscriber.get_one(timeout=5)
            assert message is None

    async def test_min_pending_consumer_overflow(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub = broker.subscriber(
            f"{queue}.*",
            stream=stream,
            priority_policy=PriorityPolicy.OVERFLOW,
            priority_groups=["A"],
            priority_group="A",
            pull_sub=PullSub(1, min_pending=5),
        )

        publisher = broker.publisher(f"{queue}.msg")

        async with self.patch_broker(broker):
            await broker.start()

            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")

            msg1 = await sub.get_one(timeout=1.0)
            assert msg1 is None

            await publisher.publish("test-4")
            await publisher.publish("test-5")

            msg2 = await sub.get_one(timeout=2.0)
            assert msg2 is not None

    async def test_min_ack_pending_consumer_overflow(
        self,
        queue: str,
    ) -> None:
        consumer_name = "OVERFLOW"
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub1 = broker.subscriber(
            f"{queue}.*",
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.OVERFLOW,
            priority_groups=["A"],
            priority_group="A",
            pull_sub=PullSub(1),
        )

        sub2 = broker.subscriber(
            f"{queue}.*",
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.OVERFLOW,
            priority_groups=["A"],
            priority_group="A",
            pull_sub=PullSub(1, min_ack_pending=2),
        )

        publisher = broker.publisher(f"{queue}.msg")

        async with self.patch_broker(broker):
            await broker.start()

            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")
            index_message = 0
            async for _ in sub1:
                index_message += 1
                if index_message == 2:
                    break
            msg = await sub2.get_one(timeout=1.0)

            assert msg is not None

    async def test_consumer_pinned(self, queue: str) -> None:
        consumer_name = "PINNED"
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub1 = broker.subscriber(
            queue,
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.PINNED,
            priority_groups=["A"],
            priority_group="A",
            priority_timeout=1.0,
            pull_sub=PullSub(1),
        )

        sub2 = broker.subscriber(
            queue,
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.PINNED,
            priority_groups=["A"],
            priority_group="A",
            priority_timeout=1.0,
            pull_sub=PullSub(1),
        )

        publisher = broker.publisher(queue)

        async with self.patch_broker(broker):
            await broker.start()
            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")
            await publisher.publish("test-4")
            msg1 = await sub1.get_one()
            msg2 = await sub2.get_one(timeout=0.5)

            assert msg1 is not None

            pin_id = msg1.headers.get("Nats-Pin-Id", None)

            assert msg1.headers == IsPartialDict({"Nats-Pin-Id": IsStr})
            assert msg2 is None

            await asyncio.sleep(1.5)

            msg1 = await sub1.get_one()

            assert msg1 is not None

            assert msg1.headers == IsPartialDict({"Nats-Pin-Id": IsStr})
            assert msg1.headers != IsPartialDict({"Nats-Pin-Id": pin_id})

    async def test_consumer_unpin(self, queue: str) -> None:
        consumer_name = "UNPIN"
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub1 = broker.subscriber(
            queue,
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.PINNED,
            priority_groups=["A"],
            priority_group="A",
            priority_timeout=50.0,
            pull_sub=PullSub(1),
        )

        sub2 = broker.subscriber(
            queue,
            stream=stream,
            durable=consumer_name,
            priority_policy=PriorityPolicy.PINNED,
            priority_groups=["A"],
            priority_group="A",
            priority_timeout=50.0,
            pull_sub=PullSub(1),
            name=consumer_name,
        )

        publisher = broker.publisher(queue)

        async with self.patch_broker(broker):
            await broker.start()
            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")
            await publisher.publish("test-4")
            msg1 = await sub1.get_one()
            msg2 = await sub2.get_one(timeout=0.5)

            assert msg1 is not None
            assert msg1.headers == IsPartialDict({"Nats-Pin-Id": IsStr})

            assert msg2 is None

            stream_context = broker.config.connection_state.stream
            await stream_context.unpin_consumer(stream.name, consumer_name, "A")

            msg2 = await sub2.get_one(timeout=0.5)

            assert msg2 is not None

    async def test_consumer_overflow_with_config(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub = broker.subscriber(
            f"{queue}.*",
            stream=stream,
            config=ConsumerConfig(
                priority_policy=PriorityPolicy.OVERFLOW,
                priority_groups=["A"],
            ),
            priority_group="A",
            pull_sub=PullSub(1, min_pending=5),
        )

        publisher = broker.publisher(f"{queue}.msg")

        async with self.patch_broker(broker):
            await broker.start()

            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")

            msg1 = await sub.get_one(timeout=1.0)
            assert msg1 is None

            await publisher.publish("test-4")
            await publisher.publish("test-5")

            msg2 = await sub.get_one(timeout=2.0)
            assert msg2 is not None

    async def test_min_pending_consumer_overflow_concurrent(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])

        sub = broker.subscriber(
            f"{queue}.*",
            stream=stream,
            priority_policy=PriorityPolicy.OVERFLOW,
            priority_groups=["A"],
            priority_group="A",
            pull_sub=PullSub(1, min_pending=5),
            max_workers=2,
        )

        publisher = broker.publisher(f"{queue}.msg")

        @sub
        async def handler(msg: Any) -> None:
            event.set()

        async with self.patch_broker(broker):
            await broker.start()

            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")

            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(event.wait(), timeout=0.5)

            assert not event.is_set()

            await publisher.publish("test-4")
            await publisher.publish("test-5")

            await asyncio.wait_for(event.wait(), timeout=2.0)
            assert event.is_set()

    async def test_consumer_prioritized(self, queue: str, event: asyncio.Event):
        broker = self.get_broker(apply_types=True)
        stream = JStream(queue, subjects=[f"{queue}.*"])
        total_messages = 4
        high_priority_msgs = []
        low_priority_msgs = []
        config = ConsumerConfig(
            priority_policy=PriorityPolicy.PRIORITIZED,
            priority_groups=["A"],
        )

        publisher = broker.publisher(f"{queue}.msg")

        def _on_messages_received():
            count = len(high_priority_msgs) + len(low_priority_msgs)
            if count >= total_messages:
                event.set()

        @broker.subscriber(
            f"{queue}.*",
            stream=stream,
            config=config,
            priority_group="A",
            pull_sub=PullSub(4, timeout=2, priority=1, batch=True),
            durable="prioritized",
        )
        async def low_priority_handler(msg: Any) -> None:
            low_priority_msgs.extend(msg)
            _on_messages_received()

        @broker.subscriber(
            f"{queue}.*",
            stream=stream,
            config=config,
            priority_group="A",
            pull_sub=PullSub(3, timeout=2, priority=0, batch=True),
            durable="prioritized",
        )
        async def high_priority_handler(msg: Any) -> None:
            high_priority_msgs.extend(msg)
            _on_messages_received()

        async def _wait_for_counts():
            await event.wait()
            assert len(high_priority_msgs) + len(low_priority_msgs) >= total_messages

        async with self.patch_broker(broker):
            await broker.start()

            await publisher.publish("test-1")
            await publisher.publish("test-2")
            await publisher.publish("test-3")
            await publisher.publish("test-4")

            await asyncio.wait_for(
                _wait_for_counts(),
                timeout=5.0,
            )

            assert len(high_priority_msgs) == 3
            assert len(low_priority_msgs) == 1
