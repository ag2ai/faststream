import asyncio
from typing import Any

import pytest
from nats.js.api import ObjectInfo
from nats.js.kv import KeyValue

from faststream import BaseMiddleware
from faststream.exceptions import SetupError
from faststream.nats import (
    ConsumerConfig,
    JStream,
    ObjWatch,
    PullSub,
)
from faststream.nats.testing import FakeProducer
from tests.brokers.base.testclient import BrokerTestclientTestcase
from tests.marks import require_aiopika

from .basic import NatsMemoryTestcaseConfig


@pytest.mark.nats()
@pytest.mark.asyncio()
class TestTestclient(NatsMemoryTestcaseConfig, BrokerTestclientTestcase):
    async def test_assert_called_once_with_path(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(f"{queue}.{{level}}")
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hi", f"{queue}.info")

            await m.assert_called_once_with("hi", path={"level": "info"})

            # Path matches exactly: a template never leaves stray keys behind
            with pytest.raises(AssertionError, match="path: expected"):
                await m.assert_called_once_with(path={})

    @pytest.mark.asyncio()
    async def test_stream_publish(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker(apply_types=False)

        @pub_broker.subscriber(queue, stream="test")
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(pub_broker) as br:
            await br.publish("Hi!", queue, stream="test")
            m.mock.assert_called_once_with("Hi!")

    async def test_publish_batch(self, queue: str) -> None:
        broker = self.get_broker()
        received: list[Any] = []

        @broker.subscriber(queue, stream=JStream(queue, allow_atomic=True))
        async def handler(msg: Any) -> None:
            received.append(msg)

        async with self.patch_broker(broker) as br:
            ack = await br.publish_batch(1, "hi", {"n": 2}, subject=queue, stream=queue)

        assert received == [1, "hi", {"n": 2}]
        assert (ack.stream, ack.seq) == (queue, 3)

    async def test_increment_counter(self, queue: str) -> None:
        broker = self.get_broker()
        received: list[Any] = []

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handler(msg: Any) -> None:
            received.append(msg)

        async with self.patch_broker(broker) as br:
            values = [
                await br.increment_counter(queue),
                await br.increment_counter(queue, 5),
                await br.increment_counter(queue, -2),
            ]

        assert values == [1, 6, 4]
        assert received == [{"val": "1"}, {"val": "6"}, {"val": "4"}]

    async def test_increment_counter_reaches_other_broker(self, queue: str) -> None:
        broker = self.get_broker()
        broker2 = self.get_broker()
        received: list[Any] = []

        @broker2.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handler(msg: Any) -> None:
            received.append(msg)

        async with self.patch_broker(broker, broker2) as (br, _):
            value = await br.increment_counter(queue, 2)

        assert value == 2
        assert received == [{"val": "2"}]

    async def test_brokers_share_counter_values(self, queue: str) -> None:
        broker = self.get_broker()
        broker2 = self.get_broker()

        async with self.patch_broker(broker, broker2) as (br, br2):
            values = [
                await br.increment_counter(queue),
                await br2.increment_counter(queue, 2),
                await br.increment_counter(queue, -1),
            ]

        assert values == [1, 3, 2]

    @pytest.mark.asyncio()
    async def test_wrong_stream_publish(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker(apply_types=False)

        @pub_broker.subscriber(queue)
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(pub_broker) as br:
            await br.publish("Hi!", queue, stream="test")
            assert not m.mock.called

    @pytest.mark.connected()
    async def test_with_real_testclient(self, queue: str, event: asyncio.Event) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        def subscriber(m: Any) -> None:
            event.set()

        async with self.patch_broker(broker, with_real=True) as br:
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()

    @pytest.mark.connected()
    async def test_inbox_prefix_with_real(
        self,
    ) -> None:
        broker = self.get_broker(inbox_prefix="test")

        async with self.patch_broker(broker, with_real=True) as br:
            connection = await br.connect()
            assert connection._inbox_prefix == b"test"
            assert "test" in str(connection.new_inbox())

    async def test_respect_middleware(self, queue: str) -> None:
        routes: list[Any] = []

        class Middleware(BaseMiddleware):
            async def on_receive(self) -> None:
                routes.append(None)
                return await super().on_receive()

        broker = self.get_broker(middlewares=(Middleware,))

        @broker.subscriber(queue)
        async def h1(m: Any) -> None: ...

        @broker.subscriber(queue + "1")
        async def h2(m: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("", queue)
            await br.publish("", queue + "1")

        assert len(routes) == 2

    @pytest.mark.connected()
    async def test_real_respect_middleware(self, queue: str) -> None:
        routes: list[Any] = []

        class Middleware(BaseMiddleware):
            async def on_receive(self) -> None:
                routes.append(None)
                return await super().on_receive()

        broker = self.get_broker(middlewares=(Middleware,))

        @broker.subscriber(queue)
        async def h1(m: Any) -> None: ...

        @broker.subscriber(queue + "1")
        async def h2(m: Any) -> None: ...

        async with self.patch_broker(broker, with_real=True) as br:
            await br.publish("", queue)
            await br.publish("", queue + "1")
            await h1.wait_call(3)
            await h2.wait_call(3)

        assert len(routes) == 2

    async def test_js_subscriber_mock(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue, stream=stream)
        async def m(msg: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue, stream=stream.name)
            m.mock.assert_called_once_with("hello")

    async def test_js_publisher_mock(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker()

        publisher = broker.publisher(queue + "resp")

        @publisher
        @broker.subscriber(queue, stream=stream)
        async def m(msg: Any) -> str:
            return "response"

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue, stream=stream.name)
            publisher.mock.assert_called_with("response")

    async def test_any_subject_routing(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("test.*.subj.*")
        def subscriber(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", "test.a.subj.b")
            subscriber.mock.assert_called_once_with("hello")

    async def test_ending_subject_routing(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("test.>")
        def subscriber(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", "test.a.subj.b")
            subscriber.mock.assert_called_once_with("hello")

    async def test_mixed_subject_routing(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("*.*.subj.>")
        def subscriber(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", "test.a.subj.b.c")
            subscriber.mock.assert_called_once_with("hello")

    async def test_consume_pull(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue, stream=stream, pull_sub=PullSub(1))
        def subscriber(m: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            subscriber.mock.assert_called_once_with("hello")

    async def test_consume_batch(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            queue,
            stream=stream,
            pull_sub=PullSub(1, batch=True),
        )
        def subscriber(m: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)
            subscriber.mock.assert_called_once_with(["hello"])

    async def test_consume_with_subject_filter(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(
            config=ConsumerConfig(filter_subjects=[f"{queue}.a"]),
            stream=JStream(queue, subjects=[f"{queue}.*"]),
        )
        def subscriber(m: Any) -> None:
            pass

        async with self.patch_broker(broker) as br:
            await br.publish(1, f"{queue}.b")
            await br.publish(2, f"{queue}.a")
            subscriber.mock.assert_called_once_with(2)

    async def test_assertions_take_the_nats_fields(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(f"{queue}.*")
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", f"{queue}.info")

            await handle.assert_called_once_with("hello", subject=f"{queue}.info")
            await handle.assert_called_with(subject=f"{queue}.info")
            await handle.assert_any_call(subject=f"{queue}.info")

            with pytest.raises(
                AssertionError,
                match=f"subject: expected '{queue}.error', got '{queue}.info'",
            ):
                await handle.assert_called_once_with("hello", subject=f"{queue}.error")

    async def test_publisher_assertions_take_the_nats_fields(self, queue: str) -> None:
        broker = self.get_broker()

        publisher = broker.publisher(f"{queue}.out")

        @broker.subscriber(queue)
        async def handle(msg: Any) -> None:
            await publisher.publish("response")

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)

            await publisher.assert_called_once_with("response", subject=f"{queue}.out")
            await publisher.assert_called_with(subject=f"{queue}.out")
            await publisher.assert_any_call(subject=f"{queue}.out")

    async def test_batch_assert_called_once_with(
        self,
        queue: str,
        stream: JStream,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue, stream=stream, pull_sub=PullSub(1, batch=True))
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)

            await m.assert_called_once_with(["hello"])

            # A batch has one subject per message, so there is no single answer
            with pytest.raises(SetupError, match=r"received a batch.*subject"):
                await m.assert_called_once_with(subject=queue)

    async def test_subject_is_not_a_key_value_field(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(queue, kv_watch=queue)

        @subscriber
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker):
            # The test broker publishes core messages only: an entry goes in by hand
            await subscriber.process_message(
                KeyValue.Entry(
                    bucket=queue,
                    key=queue,
                    value=b"hello",
                    revision=1,
                    delta=0,
                    created=0,
                    operation=None,
                )
            )

            await handle.assert_called_once_with(b"hello")

            with pytest.raises(SetupError, match="not a field of a key-value message"):
                await handle.assert_called_once_with(subject=queue)

    async def test_subject_is_not_an_object_store_field(self, queue: str) -> None:
        broker = self.get_broker()
        subscriber = broker.subscriber(queue, obj_watch=ObjWatch())

        @subscriber
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker):
            # The test broker publishes core messages only: an object goes in by hand
            await subscriber.process_message(
                ObjectInfo(name="file", bucket=queue, nuid="1"),
            )

            await handle.assert_called_once_with("file")

            with pytest.raises(
                SetupError, match="not a field of an object-store message"
            ):
                await handle.assert_called_once_with(subject=queue)

    @require_aiopika
    async def test_nats_fields_refuse_another_brokers_message(self, queue: str) -> None:
        from faststream.rabbit import RabbitBroker, TestRabbitBroker  # ruff: ignore[import-outside-top-level]

        broker = self.get_broker()
        rabbit = RabbitBroker()

        # The first decorator decides the wrapper class: NATS's here
        @broker.subscriber(queue)
        async def handle(msg: Any) -> None: ...

        _ = rabbit.subscriber(queue)(handle)

        async with self.patch_broker(broker), TestRabbitBroker(rabbit):
            await rabbit.publish("hello", queue)

            await handle.assert_called_once_with("hello")

            with pytest.raises(SetupError, match="`subject` is a NATS field"):
                await handle.assert_called_once_with("hello", subject=queue)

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

    @pytest.mark.xfail(reason="https://github.com/ag2ai/faststream/issues/2513")
    async def test_publisher_without_destination(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2513."""
        broker = self.get_broker()

        # use two publishers to check that we don't have conflicts
        publisher = broker.publisher(subject="")
        another_publisher = broker.publisher(subject="")

        async with self.patch_broker(broker):
            await publisher.publish(None, subject="new-key")
            publisher.mock.assert_called_once()

            await another_publisher.publish(None, subject="new-key")
            another_publisher.mock.assert_called_once()
