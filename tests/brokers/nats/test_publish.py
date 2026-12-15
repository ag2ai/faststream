import asyncio
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from nats.js.errors import BadRequestError, NotFoundError

from faststream import Context
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import FeatureNotSupportedException
from faststream.nats import JStream, NatsBroker, NatsMessage, NatsResponse, Schedule
from tests.brokers.base.publish import BrokerPublishTestcase

from .basic import NatsTestcaseConfig

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import SendableMessage


@pytest.mark.connected()
@pytest.mark.nats()
class TestPublish(NatsTestcaseConfig, BrokerPublishTestcase):
    """Test publish method of NATS broker."""

    @pytest.mark.asyncio()
    async def test_response(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        @pub_broker.subscriber(queue)
        @pub_broker.publisher(queue + "1")
        async def handle() -> Any:
            return NatsResponse(1, correlation_id="1")

        @pub_broker.subscriber(queue + "1")
        async def handle_next(msg: Any = Context("message")) -> None:
            mock(
                body=msg.body,
                correlation_id=msg.correlation_id,
            )
            event.set()

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue, correlation_id="wrong")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        mock.assert_called_once_with(
            body=b"1",
            correlation_id="1",
        )

    @pytest.mark.asyncio()
    async def test_response_for_rpc(
        self,
        queue: str,
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        @pub_broker.subscriber(queue)
        async def handle() -> Any:
            return NatsResponse("Hi!", correlation_id="1")

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            response = await asyncio.wait_for(
                br.request("", queue),
                timeout=3,
            )

            assert await response.decode() == "Hi!", response

    @pytest.mark.asyncio()
    async def test_broker_publish_with_message_ttl(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        stream = JStream(queue, allow_msg_ttl=True)
        broker = self.get_broker()

        @broker.subscriber(queue, stream=stream)
        async def handler(msg: Any) -> None:
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            await broker.publish(None, queue, msg_ttl=1.0, stream=stream.name)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 1

            await asyncio.sleep(2)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 0

        assert event.is_set()

    @pytest.mark.asyncio()
    async def test_publish_with_message_ttl(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        stream = JStream(queue, allow_msg_ttl=True)
        broker = self.get_broker()

        publisher = broker.publisher(queue, stream=stream)

        @broker.subscriber(queue, stream=stream)
        async def handler(msg: Any) -> None:
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            await publisher.publish(None, msg_ttl=1.0)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 1

            await asyncio.sleep(2)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 0

        assert event.is_set()

    @pytest.mark.asyncio()
    async def test_publish_with_message_ttl_without_js(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        async with self.patch_broker(broker):
            await broker.start()
            with pytest.raises(FeatureNotSupportedException):
                await broker.publish(None, f"{queue}.msg", msg_ttl=1.0)

    @pytest.mark.asyncio()
    async def test_publish_batch_with_message_ttl(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        stream = JStream(queue, allow_msg_ttl=True, allow_atomic=True)
        broker = self.get_broker()

        @broker.subscriber(queue, stream=stream)
        async def handler(msg: Any) -> None:
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            await broker.publish_batch(1, "hi", subject=queue, stream=queue, msg_ttl=1.0)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 2

            await asyncio.sleep(2)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 0

        assert event.is_set()

    @pytest.mark.asyncio()
    async def test_publisher_with_message_ttl(
        self,
        queue: str,
        event: asyncio.Event,
    ) -> None:
        stream = JStream(queue, allow_msg_ttl=True)
        broker = self.get_broker()
        publisher = broker.publisher(queue, msg_ttl=1.0, stream=stream)

        @broker.subscriber(queue, stream=stream)
        async def handler(msg: Any) -> None:
            event.set()

        async with self.patch_broker(broker):
            await broker.start()
            stream_context = broker.config.connection_state.stream
            await publisher.publish(None)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 1

            await asyncio.sleep(2)

            stream_info = await stream_context.stream_info(stream.name)
            assert stream_info.state.messages == 0

        assert event.is_set()


@pytest.mark.asyncio()
@pytest.mark.nats()
@pytest.mark.connected()
async def test_publish_with_schedule(
    queue: str,
    mock: MagicMock,
    event: asyncio.Event,
) -> None:
    pub_broker = NatsBroker()
    async with pub_broker:
        assert pub_broker._connection is not None
        await pub_broker._connection.jetstream().add_stream(
            name=queue,
            subjects=[f"{queue}.>"],
        )

        schedule_time = datetime.now(tz=timezone.utc) + timedelta(seconds=0.1)
        schedule_target = f"{queue}.{uuid4()}"

        @pub_broker.subscriber(
            schedule_target, stream=JStream(queue, allow_msg_schedules=True)
        )
        async def handle(body: dict[str, Any], msg: NatsMessage) -> None:
            mock(body)
            event.set()

        await pub_broker.start()

        await pub_broker.publish(
            {"type": "do_something"},
            f"{queue}.subject",
            schedule=Schedule(schedule_time, schedule_target),
            stream=queue,
            timeout=10,
        )

        await asyncio.wait_for(event.wait(), timeout=5)

    assert event.is_set()
    mock.assert_called_once_with({"type": "do_something"})


@pytest.mark.nats()
@pytest.mark.connected()
class TestAtomicBatchPublish(NatsTestcaseConfig):
    @pytest.mark.asyncio()
    async def test_stream_declares_allow_atomic(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue, allow_atomic=True))
        async def handle() -> None: ...

        async with broker:
            await broker.start()
            client = await broker.connect()
            info = await client.jetstream().stream_info(queue)

        assert info.config.allow_atomic is True

    @pytest.mark.asyncio()
    async def test_publish_batch_stores_all_messages(
        self, queue: str, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)
        received: list[tuple[str, str | None, str]] = []

        @broker.subscriber(queue, stream=JStream(queue, allow_atomic=True))
        async def handle(body: str, msg: NatsMessage) -> None:
            received.append((body, msg.headers.get("x-key"), msg.correlation_id))
            if len(received) == 3:
                event.set()

        async with broker:
            await broker.start()
            ack = await broker.publish_batch(
                "first",
                "second",
                "third",
                subject=queue,
                headers={"x-key": "value"},
                correlation_id="batch",
                stream=queue,
            )
            await asyncio.wait_for(event.wait(), timeout=3)

        assert (ack.stream, ack.seq) == (queue, 3)
        assert received == [
            ("first", "value", "batch"),
            ("second", "value", "batch"),
            ("third", "value", "batch"),
        ]

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("batch_id", "expected"),
        (
            pytest.param("manual", "manual", id="manual-batch-id"),
            pytest.param(None, "generated", id="id-generator"),
        ),
    )
    async def test_publish_batch_sets_batch_id(
        self,
        queue: str,
        batch_id: str | None,
        expected: str,
        event: asyncio.Event,
    ) -> None:
        broker = self.get_broker(apply_types=True, id_generator=lambda: "generated")
        received: list[str | None] = []

        @broker.subscriber(queue, stream=JStream(queue, allow_atomic=True))
        async def handle(msg: NatsMessage) -> None:
            received.append(msg.headers.get("Nats-Batch-Id"))
            if len(received) == 2:
                event.set()

        async with broker:
            await broker.start()
            await broker.publish_batch(
                "first",
                "second",
                subject=queue,
                batch_id=batch_id,
            )
            await asyncio.wait_for(event.wait(), timeout=3)

        assert received == [expected, expected]

    @pytest.mark.asyncio()
    async def test_publish_batch_needs_allow_atomic(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue))
        async def handle() -> None: ...

        async with broker:
            await broker.start()

            with pytest.raises(BadRequestError, match="atomic publish is disabled"):
                await broker.publish_batch("first", "second", subject=queue)

            client = await broker.connect()
            info = await client.jetstream().stream_info(queue)

        # The stream rejects the full batch, not only the commit message
        assert info.state.messages == 0


@pytest.mark.nats()
@pytest.mark.connected()
class TestCounter(NatsTestcaseConfig):
    @pytest.mark.asyncio()
    async def test_stream_declares_allow_msg_counter(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handle() -> None: ...

        async with broker:
            await broker.start()
            client = await broker.connect()
            info = await client.jetstream().stream_info(queue)

        assert info.config.allow_msg_counter is True

    @pytest.mark.asyncio()
    async def test_increment_counter_returns_the_value(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handle() -> None: ...

        async with broker:
            await broker.start()
            values = [
                await broker.increment_counter(queue),
                await broker.increment_counter(queue, 5),
                await broker.increment_counter(queue, -2),
                await broker.increment_counter(queue, 10**30),
            ]
            current = await broker.get_counter(queue, stream=queue)

        assert values == [1, 6, 4, 10**30 + 4]
        assert current == 10**30 + 4

    @pytest.mark.asyncio()
    async def test_subscriber_gets_the_counter_value(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handle(body: Any, msg: NatsMessage) -> None:
            mock(body, msg.headers.get("Nats-Incr"))
            event.set()

        async with broker:
            await broker.start()
            await broker.increment_counter(queue, 3)
            await asyncio.wait_for(event.wait(), timeout=3)

        mock.assert_called_once_with({"val": "3"}, "+3")

    @pytest.mark.asyncio()
    async def test_increment_counter_needs_allow_msg_counter(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue))
        async def handle() -> None: ...

        async with broker:
            await broker.start()

            with pytest.raises(BadRequestError, match="counter"):
                await broker.increment_counter(queue)

    @pytest.mark.asyncio()
    async def test_get_counter_without_a_value(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handle() -> None: ...

        async with broker:
            await broker.start()

            with pytest.raises(NotFoundError):
                await broker.get_counter(queue, stream=queue)

    @pytest.mark.asyncio()
    async def test_increment_counter_with_custom_codec(
        self,
        queue: str,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        class EncodeError(Exception):
            pass

        class FailingEncodeCodec(DefaultCodec):
            async def encode(
                self,
                msg: "SendableMessage",
                serializer: "SerializerProto | None" = None,
            ) -> tuple[bytes, str | None]:
                raise EncodeError

        broker = self.get_broker(apply_types=True, codec=FailingEncodeCodec())

        @broker.subscriber(queue, stream=JStream(queue, allow_msg_counter=True))
        async def handle(body: Any, msg: NatsMessage) -> None:
            mock(body, msg.headers.get("Nats-Incr"))
            event.set()

        async with broker:
            await broker.start()
            with pytest.raises(EncodeError):
                await broker.publish("hello", queue, stream=queue)
            value = await broker.increment_counter(queue, 3)
            await asyncio.wait_for(event.wait(), timeout=3)

        assert value == 3
        mock.assert_called_once_with({"val": "3"}, "+3")


@pytest.mark.nats()
@pytest.mark.asyncio()
async def test_publish_batch_needs_a_message() -> None:
    broker = NatsBroker()

    with pytest.raises(ValueError, match="at least one message"):
        await broker.publish_batch(subject="subject")
