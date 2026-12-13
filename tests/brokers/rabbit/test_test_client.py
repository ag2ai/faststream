import asyncio
import datetime as dt
from typing import Any
from unittest.mock import MagicMock

import pytest
from freezegun import freeze_time

from faststream import BaseMiddleware
from faststream.exceptions import SetupError, SubscriberNotFound
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)
from faststream.rabbit.annotations import RabbitMessage
from faststream.rabbit.testing import FakeProducer, _is_handler_matches, apply_pattern
from tests.brokers.base.testclient import BrokerTestclientTestcase
from tests.marks import require_aiokafka

from .basic import RabbitMemoryTestcaseConfig
from .test_publish import TestPublishWithExchange as PublishWithExchangeCase

_frozen_time = dt.datetime(2026, 2, 10, 12, 0, 0, tzinfo=dt.timezone.utc)


@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestTestclient(
    PublishWithExchangeCase, RabbitMemoryTestcaseConfig, BrokerTestclientTestcase
):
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

    async def test_direct_not_found(
        self,
    ) -> None:
        broker = self.get_broker()

        async with self.patch_broker(broker) as br:
            with pytest.raises(SubscriberNotFound):
                await br.request("", "")

    @pytest.mark.xfail(reason="https://github.com/ag2ai/faststream/issues/2513")
    async def test_publisher_without_destination(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2513."""
        broker = self.get_broker()

        # use two publishers to check that we don't have conflicts
        publisher = broker.publisher(exchange="test_exchange")
        another_publisher = broker.publisher(exchange="test_exchange")

        async with self.patch_broker(broker):
            await publisher.publish(None, routing_key="new-key")
            publisher.mock.assert_called_once()

            await another_publisher.publish(None, routing_key="new-key")
            another_publisher.mock.assert_called_once()

    async def test_consume_manual_ack(
        self,
        queue: str,
        exchange: RabbitExchange,
        event: asyncio.Event,
        event2: asyncio.Event,
        event3: asyncio.Event,
    ) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber(queue=queue, exchange=exchange)
        async def handler(msg: RabbitMessage) -> None:
            await msg.raw_message.ack()
            event.set()

        @broker.subscriber(queue=queue + "1", exchange=exchange)
        async def handler2(msg: RabbitMessage) -> None:
            await msg.raw_message.nack()
            event2.set()
            raise ValueError

        @broker.subscriber(queue=queue + "2", exchange=exchange)
        async def handler3(msg: RabbitMessage) -> None:
            await msg.raw_message.reject()
            event3.set()
            raise ValueError

        async with self.patch_broker(broker) as br:
            await asyncio.wait(
                (
                    asyncio.create_task(
                        br.publish("hello", queue=queue, exchange=exchange),
                    ),
                    asyncio.create_task(
                        br.publish("hello", queue=queue + "1", exchange=exchange),
                    ),
                    asyncio.create_task(
                        br.publish("hello", queue=queue + "2", exchange=exchange),
                    ),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                    asyncio.create_task(event3.wait()),
                ),
                timeout=3,
            )

        assert event.is_set()
        assert event2.is_set()
        assert event3.is_set()

    async def test_respect_middleware(self, queue: str) -> None:
        routes: list[Any] = []

        class Middleware(BaseMiddleware):
            async def on_receive(self) -> None:
                routes.append(None)
                return await super().on_receive()

        broker = self.get_broker(middlewares=(Middleware,))

        @broker.subscriber(queue)
        async def h1(msg: Any) -> None: ...

        @broker.subscriber(queue + "1")
        async def h2(msg: Any) -> None: ...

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
        async def h1(msg: Any) -> None: ...

        @broker.subscriber(queue + "1")
        async def h2(msg: Any) -> None: ...

        async with self.patch_broker(broker, with_real=True) as br:
            await br.publish("", queue)
            await br.publish("", queue + "1")
            await h1.wait_call(3)
            await h2.wait_call(3)

        assert len(routes) == 2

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

    async def test_assertions_take_the_rabbit_fields(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue, message_id="m1", priority=3)

            await handle.assert_called_once_with(
                "hello",
                exchange="",
                routing_key=queue,
                message_id="m1",
                priority=3,
            )
            await handle.assert_called_with(routing_key=queue, message_id="m1")
            await handle.assert_any_call(exchange="", priority=3)

            with pytest.raises(
                AssertionError,
                match=f"routing_key: expected 'other', got '{queue}'",
            ):
                await handle.assert_called_once_with("hello", routing_key="other")

    async def test_publisher_assertions_take_the_rabbit_fields(self, queue: str) -> None:
        broker = self.get_broker()

        publisher = broker.publisher(queue + "2", exchange="ex")

        @broker.subscriber(queue)
        async def handle(msg: Any) -> None:
            await publisher.publish("response", message_id="m1", priority=3)

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)

            await publisher.assert_called_once_with(
                "response",
                exchange="ex",
                routing_key=queue + "2",
                message_id="m1",
                priority=3,
            )
            await publisher.assert_called_with(routing_key=queue + "2", message_id="m1")
            await publisher.assert_any_call(exchange="ex", priority=3)

    @require_aiokafka
    async def test_rabbit_fields_refuse_another_brokers_message(self, queue: str) -> None:
        from faststream.kafka import KafkaBroker, TestKafkaBroker  # ruff: ignore[import-outside-top-level]

        broker = self.get_broker()
        kafka = KafkaBroker()

        # The first decorator decides the wrapper class: Rabbit's here
        @broker.subscriber(queue)
        async def handle(msg: Any) -> None: ...

        _ = kafka.subscriber(queue)(handle)

        async with self.patch_broker(broker), TestKafkaBroker(kafka):
            await kafka.publish("hello", queue)

            await handle.assert_called_once_with("hello")

            with pytest.raises(SetupError, match="`routing_key` is a RabbitMQ field"):
                await handle.assert_called_once_with("hello", routing_key=queue)

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("expiration", "expected"),
        (
            pytest.param(None, None, id="none"),
            pytest.param(1, 1, id="int"),
            pytest.param(1.5, 1.5, id="float"),
            pytest.param(dt.timedelta(seconds=1.1), 1.1, id="timedelta"),
            pytest.param(_frozen_time, 0, id="datetime"),
        ),
    )
    @freeze_time(_frozen_time)
    async def test_publish_expiration_propagated(
        self, expiration: Any, expected: Any, queue: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def m(msg: RabbitMessage) -> None:
            mock(msg)

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("hello", queue, expiration=expiration)
            msg = mock.call_args[0][0]
            assert msg.raw_message.expiration == expected


@pytest.mark.rabbit()
@pytest.mark.parametrize(
    ("pattern", "current", "result"),
    (
        pytest.param("", "", True, id="empty binding and routing key"),
        pytest.param("#", "", True, id="# - empty routing key"),
        pytest.param("#.*", "", False, id="#.* - empty routing key"),
        pytest.param("*.#", "", False, id="*.# - empty routing key"),
        pytest.param("#", "1.2.3", True, id="#"),
        pytest.param("*", "1", True, id="*"),
        pytest.param("*", "1.2", False, id="* - broken"),
        pytest.param("test.*", "test.1", True, id="test.*"),
        pytest.param("test.#", "test.1", True, id="test.#"),
        pytest.param("test.#", "test", True, id="test.# - zero words"),
        pytest.param("#.test", "test", True, id="#.test - zero words"),
        pytest.param("#.*", "1", True, id="#.* - zero words"),
        pytest.param("#.test", "test.test.test", True, id="#.test - repeated word"),
        pytest.param("#.test.#", "1.2.test.1.2", True, id="#.test.#"),
        pytest.param("#.test.*", "1.2.test.1", True, id="#.test.*"),
        pytest.param("#.test.*.*", "1.2.test.1.2", True, id="#.test.*."),
        pytest.param("#.test.*.*.*", "1.2.test.1.2", False, id="#.test.*.*.* - broken"),
        pytest.param(
            "#.test.*.test.#",
            "1.2.test.1.test.1.2",
            True,
            id="#.test.*.test.#",
        ),
        pytest.param("#.*.test", "1.2.2.test", True, id="#.*.test"),
        pytest.param("#.2.*.test", "1.2.2.test", True, id="#.2.*.test"),
        pytest.param("#.*.*.test", "1.2.2.test", True, id="#.*.*.test"),
        pytest.param("*.*.*.test", "1.2.test", False, id="*.*.*.test - broken"),
        pytest.param("#.*.*.test", "1.2.test", True, id="#.*.*.test - zero words"),
        pytest.param("#.*.*.test", "1.test", False, id="#.*.*.test - broken"),
    ),
)
def test(pattern: str, current: str, result: bool) -> None:
    assert apply_pattern(pattern, current) == result


exch_direct = RabbitExchange("exchange", auto_delete=True, type=ExchangeType.DIRECT)
exch_fanout = RabbitExchange("exchange", auto_delete=True, type=ExchangeType.FANOUT)
exch_topic = RabbitExchange("exchange", auto_delete=True, type=ExchangeType.TOPIC)
exch_headers = RabbitExchange("exchange", auto_delete=True, type=ExchangeType.HEADERS)
regular_queue = RabbitQueue("test-regular-queue", auto_delete=True)

routing_key_queue = RabbitQueue(
    "test-routing-key-queue",
    auto_delete=True,
    routing_key="*.info",
)
one_key_queue = RabbitQueue(
    "test-one-key-queue",
    auto_delete=True,
    bind_arguments={"key": 1},
)
any_keys_queue = RabbitQueue(
    "test-any-keys-queue",
    auto_delete=True,
    bind_arguments={"key": 2, "key2": 2, "x-match": "any"},
)
all_keys_queue = RabbitQueue(
    "test-all-keys-queue",
    auto_delete=True,
    bind_arguments={"key": 2, "key2": 2, "x-match": "all"},
)

broker = RabbitBroker()


@pytest.mark.rabbit()
@pytest.mark.parametrize(
    (
        "queue",
        "exchange",
        "routing_key",
        "headers",
        "expected_result",
    ),
    (
        pytest.param(
            regular_queue,
            exch_direct,
            regular_queue.routing(),
            {},
            True,
            id="direct match",
        ),
        pytest.param(
            regular_queue,
            exch_direct,
            "wrong key",
            {},
            False,
            id="direct mismatch",
        ),
        pytest.param(
            regular_queue,
            exch_fanout,
            "",
            {},
            True,
            id="fanout match",
        ),
        pytest.param(
            routing_key_queue,
            exch_topic,
            "log.info",
            {},
            True,
            id="topic match",
        ),
        pytest.param(
            routing_key_queue,
            exch_topic,
            "log.wrong",
            {},
            False,
            id="topic mismatch",
        ),
        pytest.param(
            one_key_queue,
            exch_headers,
            "",
            {"key": 1},
            True,
            id="one header match",
        ),
        pytest.param(
            one_key_queue,
            exch_headers,
            "",
            {"key": "wrong"},
            False,
            id="one header mismatch",
        ),
        pytest.param(
            any_keys_queue,
            exch_headers,
            "",
            {"key2": 2},
            True,
            id="any headers match",
        ),
        pytest.param(
            any_keys_queue,
            exch_headers,
            "",
            {"key2": "wrong"},
            False,
            id="any headers mismatch",
        ),
        pytest.param(
            all_keys_queue,
            exch_headers,
            "",
            {"key": 2, "key2": 2},
            True,
            id="all headers match",
        ),
        pytest.param(
            all_keys_queue,
            exch_headers,
            "",
            {"key": "wrong", "key2": 2},
            False,
            id="all headers mismatch",
        ),
    ),
)
def test_in_memory_routing(
    queue: str,
    exchange: RabbitExchange,
    routing_key: str,
    headers: dict[str, Any],
    expected_result: bool,
) -> None:
    subscriber = broker.subscriber(queue, exchange)
    assert (
        _is_handler_matches(subscriber, routing_key, headers, exchange) is expected_result
    )
