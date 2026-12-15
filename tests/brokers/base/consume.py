import asyncio
from abc import abstractmethod
from contextlib import aclosing, suppress
from typing import Any, ClassVar
from unittest.mock import MagicMock, call, patch

import anyio
import pytest
from pydantic import BaseModel

from faststream import AckPolicy, BaseMiddleware, Context, Depends, FastStream, TestApp
from faststream.exceptions import StopConsume
from faststream.message import StreamMessage
from tests.tools import spy_decorator

from .basic import BaseTestcaseConfig


@pytest.mark.asyncio()
class MultibrokerTestcase(BaseTestcaseConfig[Any]):
    async def test_multi_consume(
        self, queue: str, mock: MagicMock, event: asyncio.Event, event2: asyncio.Event
    ) -> None:
        broker1, broker2 = self.get_broker(), self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)
        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        # A sync handler runs in a thread per broker, and two threads racing
        # between `mock()` and the count check leave `event` unset
        @broker1.subscriber(*args, **kwargs)
        @broker2.subscriber(*args2, **kwargs2)
        async def subscriber(m: Any) -> None:
            mock()
            if mock.call_count == 1:
                event.set()
            else:
                event2.set()

        app = FastStream(broker1, broker2)

        async with (
            self.patch_broker(broker1) as br1,
            self.patch_broker(broker2) as br2,
            TestApp(app),
        ):
            await asyncio.wait(
                (
                    asyncio.create_task(br1.publish("hello", queue)),
                    asyncio.create_task(br2.publish("hello", queue + "1")),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        assert event2.is_set()
        assert mock.call_count == 2

    async def test_another_broker_publisher(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker1, broker2 = self.get_broker(), self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @broker1.subscriber(*args, **kwargs)
        @broker2.publisher(queue + "1")
        def subscriber(m: Any) -> Any:
            return m

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        # publisher sends message to the same broker
        @broker2.subscriber(*args2, **kwargs2)
        def subscriber2(m: Any) -> None:
            mock(m)
            event.set()

        app = FastStream(broker1, broker2)

        async with (
            self.patch_broker(broker1) as br1,
            self.patch_broker(broker2),
            TestApp(app),
        ):
            await asyncio.wait(
                (
                    asyncio.create_task(br1.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        mock.assert_called_once_with("hello")

    async def test_crossbroker_publisher(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker1, broker2 = self.get_broker(), self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @broker1.subscriber(*args, **kwargs)
        @broker2.publisher(queue + "1")
        def subscriber(m: Any) -> Any:
            return m

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        # publisher sends message to another broker
        @broker1.subscriber(*args2, **kwargs2)
        def subscriber2(m: Any) -> None:
            mock(m)
            event.set()

        app = FastStream(broker1, broker2)

        async with (
            self.patch_broker(broker1, broker2) as (br1, _),
            TestApp(app),
        ):
            await asyncio.wait(
                (
                    asyncio.create_task(br1.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        mock.assert_called_once_with("hello")


@pytest.mark.asyncio()
class BrokerConsumeTestcase(MultibrokerTestcase, BaseTestcaseConfig[Any]):
    async def test_consume(self, queue: str, event: asyncio.Event) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @consume_broker.subscriber(*args, **kwargs)
        def subscriber(m: Any) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()

    async def test_consume_from_multi(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)
        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        @consume_broker.subscriber(*args, **kwargs)
        @consume_broker.subscriber(*args2, **kwargs2)
        def subscriber(m: Any) -> None:
            mock()
            if not event.is_set():
                event.set()
            else:
                event2.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(br.publish("hello", queue + "1")),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        assert event2.is_set()
        assert mock.call_count == 2

    async def test_consume_double(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @consume_broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            mock()
            if not event.is_set():
                event.set()
            else:
                event2.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event2.is_set()
        assert event.is_set()
        assert mock.call_count == 2

    async def test_different_consume(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @consume_broker.subscriber(*args, **kwargs)
        def handler(m: Any) -> None:
            mock.handler()
            event.set()

        another_topic = queue + "1"
        args, kwargs = self.get_subscriber_params(another_topic)

        @consume_broker.subscriber(*args, **kwargs)
        def handler2(m: Any) -> None:
            mock.handler2()
            event2.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(br.publish("hello", another_topic)),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        assert event2.is_set()
        mock.handler.assert_called_once()
        mock.handler2.assert_called_once()

    async def test_consume_with_filter(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(
            queue,
        )

        sub = consume_broker.subscriber(*args, **kwargs)

        @sub(filter=lambda m: m.content_type == "application/json")
        async def handler(m: Any) -> None:
            mock.handler(m)
            event.set()

        @sub
        async def handler2(m: Any) -> None:
            mock.handler2(m)
            event2.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish({"msg": "hello"}, queue)),
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        assert event2.is_set()
        mock.handler.assert_called_once_with({"msg": "hello"})
        mock.handler2.assert_called_once_with("hello")

    async def test_consume_validate_false(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker(
            apply_types=True,
            serializer=None,
        )

        class Foo(BaseModel):
            x: int

        def dependency() -> str:
            return "100"

        args, kwargs = self.get_subscriber_params(queue)

        @consume_broker.subscriber(*args, **kwargs)
        async def handler(
            m: Foo,
            dep: int = Depends(dependency),
            broker: Any = Context(),
        ) -> None:
            mock(m, dep, broker)
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish({"x": 1}, queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

            assert event.is_set()
            mock.assert_called_once_with({"x": 1}, "100", consume_broker)

    async def test_dynamic_sub(self, queue: str, event: asyncio.Event) -> None:
        consume_broker = self.get_broker()

        async def subscriber(m: Any) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            args, kwargs = self.get_subscriber_params(queue)
            sub = br.subscriber(*args, **kwargs)
            sub(subscriber)
            await sub.start()

            await br.publish("hello", queue)

            with anyio.move_on_after(self.timeout):
                await event.wait()

            await sub.stop()

        assert event.is_set()

    async def test_sub_start_use_context_manager(
        self, queue: str, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        async def subscriber(m: Any) -> None:
            event.set()

        async with self.patch_broker(consume_broker) as br:
            await br.start()

            args, kwargs = self.get_subscriber_params(queue)
            sub = br.subscriber(*args, **kwargs)
            sub(subscriber)

            async with sub:
                await br.publish("hello", queue)

                with anyio.move_on_after(self.timeout):
                    await event.wait()

        assert event.is_set()

    async def test_get_one_conflicts_with_handler(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue)
        subscriber = broker.subscriber(*args, **kwargs)

        @subscriber
        async def t() -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()

            with pytest.raises(AssertionError):
                await subscriber.get_one(timeout=1e-24)

    @pytest.mark.parametrize(
        "ack_policy",
        (
            pytest.param(AckPolicy.ACK, id="ack"),
            pytest.param(
                AckPolicy.REJECT_ON_ERROR,
                id="reject_on_error",
                marks=[
                    pytest.mark.filterwarnings(
                        "ignore:AckPolicy.REJECT_ON_ERROR has the same effect"
                    )
                ],
            ),
            pytest.param(AckPolicy.NACK_ON_ERROR, id="nack_on_error"),
        ),
    )
    async def test_consume_cancel_skips_ack_nack_reject(
        self,
        queue: str,
        ack_policy: AckPolicy,
        event: asyncio.Event,
    ) -> None:
        broker = self.get_broker(graceful_timeout=0.2)
        args, kwargs = self.get_ack_subscriber_params(queue, ack_policy=ack_policy)

        @broker.subscriber(*args, **kwargs)
        async def handler(_msg: Any) -> None:
            event.set()
            await asyncio.sleep(60)

        with (
            patch.object(
                StreamMessage,
                "nack",
                spy_decorator(StreamMessage.nack),
            ) as nack,
            patch.object(
                StreamMessage,
                "ack",
                spy_decorator(StreamMessage.ack),
            ) as ack,
            patch.object(
                StreamMessage,
                "reject",
                spy_decorator(StreamMessage.reject),
            ) as reject,
        ):
            async with self.patch_broker(broker) as br:
                await br.start()
                publish_task = asyncio.create_task(
                    self.publish_to_ack_subscriber(br, queue, "hello"),
                )
                await asyncio.wait_for(event.wait(), timeout=self.timeout)

                # TestBroker awaits the handler inside publish; real brokers
                # return after enqueue, so cancel publish when still running.
                # Otherwise broker context exit stops and cancels after
                # graceful_timeout.
                if not publish_task.done():
                    publish_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await publish_task
                else:
                    await publish_task

        nack.mock.assert_not_awaited()
        ack.mock.assert_not_awaited()
        reject.mock.assert_not_awaited()

    async def test_consume_acks_on_middleware_error(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        class FailingMiddleware(BaseMiddleware):
            async def on_receive(self) -> None:
                raise ValueError

        broker = self.get_broker()
        broker.add_middleware(FailingMiddleware)
        args, kwargs = self.get_ack_subscriber_params(queue, ack_policy=AckPolicy.ACK)

        @broker.subscriber(*args, **kwargs)
        async def handler(_msg: Any) -> None: ...

        with patch.object(StreamMessage, "ack", spy_decorator(StreamMessage.ack)) as ack:
            ack.mock.side_effect = lambda *_, **__: event.set()

            async with self.patch_broker(broker) as br:
                await br.start()

                with suppress(ValueError):
                    await self.publish_to_ack_subscriber(br, queue, "hello")

                await asyncio.wait_for(event.wait(), timeout=self.timeout)

        ack.mock.assert_awaited_once()


class HandlerError(Exception): ...


# In-memory only: TestBroker awaits the handler inside publish, so the
# acknowledgement has settled when publish raises.
@pytest.mark.asyncio()
# MQTT warns where a broker is given NACK_ON_ERROR
@pytest.mark.filterwarnings("ignore:MQTT has no nack primitive")
class SubscriberAckPolicyTestcase(BaseTestcaseConfig[Any]):
    async def test_failed_handler_settles_with_inherited_policy(
        self,
        queue: str,
    ) -> None:
        """A failed handler declared before `include_router` nacks, as the broker asks."""
        broker = self.get_broker(apply_types=True, ack_policy=AckPolicy.NACK_ON_ERROR)
        router = self.get_router()
        args, kwargs = self.get_ack_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def handler(_msg: Any) -> None:
            raise HandlerError

        # The router joins the broker after its subscriber was declared
        broker.include_router(router)

        with (
            patch.object(
                StreamMessage,
                "ack",
                spy_decorator(StreamMessage.ack),
            ) as ack,
            patch.object(
                StreamMessage,
                "nack",
                spy_decorator(StreamMessage.nack),
            ) as nack,
            patch.object(
                StreamMessage,
                "reject",
                spy_decorator(StreamMessage.reject),
            ) as reject,
        ):
            async with self.patch_broker(broker) as br:
                await br.start()
                with pytest.raises(HandlerError):
                    await self.publish_to_ack_subscriber(br, queue, "hello")

        # Nacked, as the broker asks, and settled no other way
        assert (
            ack.mock.await_count,
            nack.mock.await_count,
            reject.mock.await_count,
        ) == (0, int(self.nack_is_observable), 0)

    async def test_started_subscriber_keeps_its_ack_policy(self, queue: str) -> None:
        broker = self.get_broker(ack_policy=AckPolicy.ACK)
        other = self.get_broker(ack_policy=AckPolicy.NACK_ON_ERROR)
        router = self.get_router()
        args, kwargs = self.get_ack_subscriber_params(queue)
        subscriber = router.subscriber(*args, **kwargs)
        broker.include_router(router)

        async with self.patch_broker(broker):
            # The router moves to another broker while its subscriber is running
            other.include_router(router)
            while_running = subscriber.ack_policy
            # ... and returns, so the broker that started the subscriber stops it
            broker.include_router(router)

        # Stopped by now, so the next owner's policy applies
        other.include_router(router)
        assert (while_running, subscriber.ack_policy) == (
            AckPolicy.ACK,
            AckPolicy.NACK_ON_ERROR,
        )


@pytest.mark.asyncio()
class BrokerRealConsumeTestcase(BrokerConsumeTestcase):
    async def test_get_one(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)
        subscriber = broker.subscriber(*args, **kwargs)

        async with self.patch_broker(broker) as br:
            await br.start()

            async def consume() -> None:
                mock(await subscriber.get_one(timeout=self.timeout))

            async def publish() -> None:
                await anyio.sleep(1e-24)
                await br.publish("test_message", queue)

            await asyncio.wait(
                (
                    asyncio.create_task(consume()),
                    asyncio.create_task(publish()),
                ),
                timeout=self.timeout,
            )

            mock.assert_called_once()
            message = mock.call_args[0][0]
            assert message
            assert await message.decode() == "test_message", await message.decode()

    async def test_get_one_timeout(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue)
        subscriber = broker.subscriber(*args, **kwargs)

        async with self.patch_broker(broker) as br:
            await br.start()

            mock(await subscriber.get_one(timeout=1e-24))
            mock.assert_called_once_with(None)

    @pytest.mark.slow()
    async def test_stop_consume_exc(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        consume_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)
        sub = consume_broker.subscriber(*args, **kwargs)
        transport_closed = asyncio.Event()

        real_close_transport = sub._close_transport

        async def close_transport() -> None:
            await asyncio.sleep(0.1)
            await real_close_transport()
            transport_closed.set()

        @sub
        def subscriber(m: Any) -> None:
            mock()
            event.set()
            raise StopConsume

        with patch.object(sub, "_close_transport", close_transport):
            async with self.patch_broker(consume_broker) as br:
                await br.start()
                await asyncio.wait(
                    (
                        asyncio.create_task(br.publish("hello", queue)),
                        asyncio.create_task(event.wait()),
                    ),
                    timeout=self.timeout,
                )
                await transport_closed.wait()
                await br.publish("hello", queue)
                await asyncio.sleep(0.5)

        assert event.is_set()
        mock.assert_called_once()
        assert transport_closed.is_set()

    @pytest.mark.asyncio()
    async def test_iteration(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        expected_messages = ("test_message_1", "test_message_2")

        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)
        subscriber = broker.subscriber(*args, **kwargs)

        async with self.patch_broker(broker) as br:
            await br.start()

            async def publish_test_message() -> None:
                for msg in expected_messages:
                    await br.publish(msg, queue)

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

            calls = [call(msg) for msg in expected_messages]
            mock.assert_has_calls(calls=calls)


@pytest.mark.asyncio()
class KafkaTombstoneConsumeTestcase(BaseTestcaseConfig[Any]):
    native_records = (
        (b"object", b'{"x": 1}', "application/json"),
        (b"delete", None, "application/json"),
        (b"empty", b"", ""),
        (b"null", b"null", "application/json"),
    )
    expected_records: ClassVar[list[tuple[Any, bool, bytes, bytes | None, int]]] = [
        ({"x": 1}, False, b"object", b'{"x": 1}', 0),
        (b"", True, b"delete", None, 0),
        (b"", False, b"empty", b"", 0),
        (None, False, b"null", b"null", 0),
    ]

    @abstractmethod
    async def publish_native_records(
        self,
        broker: Any,
        topic: str,
        records: tuple[tuple[bytes, bytes | None, str], ...],
    ) -> None:
        """Publish with the connected broker's native Kafka producer."""
        raise NotImplementedError

    @abstractmethod
    def get_native_record_fields(self, record: Any) -> tuple[bytes, bytes | None, int]:
        """Read native key, value and partition through each Kafka driver's API."""
        raise NotImplementedError

    async def test_decodes_and_marks_native_tombstones(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        received: asyncio.Queue[tuple[Any, bool, bytes, bytes | None, int]] = (
            asyncio.Queue()
        )
        args, kwargs = self.get_subscriber_params(queue, group_id=queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(message: Any = Context("message")) -> None:
            received.put_nowait((
                await message.decode(),
                message.tombstone,
                *self.get_native_record_fields(message.raw_message),
            ))

        async with self.patch_broker(broker) as br:
            await self.publish_native_records(br, queue, self.native_records)
            await br.start()
            actual = [
                await asyncio.wait_for(received.get(), self.timeout)
                for _ in self.native_records
            ]

        assert actual == self.expected_records

    async def test_decodes_and_marks_native_tombstone_batches(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        received: asyncio.Queue[tuple[Any, bool, bytes, bytes | None, int]] = (
            asyncio.Queue()
        )
        args, kwargs = self.get_subscriber_params(queue, batch=True, group_id=queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(message: Any = Context("message")) -> None:
            decoded = await message.decode()
            for body, tombstone, raw in zip(
                decoded, message.batch_tombstones, message.raw_message, strict=True
            ):
                received.put_nowait((
                    body,
                    tombstone,
                    *self.get_native_record_fields(raw),
                ))

        async with self.patch_broker(broker) as br:
            await self.publish_native_records(br, queue, self.native_records)
            await br.start()
            actual = [
                await asyncio.wait_for(received.get(), self.timeout)
                for _ in self.native_records
            ]

        assert actual == self.expected_records

    async def test_get_one_decodes_and_marks_native_tombstones(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue, group_id=queue)
        subscriber = broker.subscriber(*args, **kwargs)
        actual = []

        async with self.patch_broker(broker) as br:
            await self.publish_native_records(br, queue, self.native_records)
            await br.start()
            for _ in self.native_records:
                message = await subscriber.get_one(timeout=self.timeout)
                assert message is not None
                actual.append((
                    await message.decode(),
                    message.tombstone,
                    *self.get_native_record_fields(message.raw_message),
                ))

        assert actual == self.expected_records

    async def test_iterator_decodes_and_marks_native_tombstones(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue, group_id=queue)
        subscriber = broker.subscriber(*args, **kwargs)
        actual = []

        async with self.patch_broker(broker) as br:
            await self.publish_native_records(br, queue, self.native_records)
            await br.start()
            async with aclosing(aiter(subscriber)) as messages:
                for _ in self.native_records:
                    message = await asyncio.wait_for(anext(messages), self.timeout)
                    actual.append((
                        await message.decode(),
                        message.tombstone,
                        *self.get_native_record_fields(message.raw_message),
                    ))

        assert actual == self.expected_records
