from typing import Any
from unittest.mock import call

import pytest

from faststream.exceptions import SetupError
from faststream.redis import ListSub, StreamSub
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.marks import require_aiopika


class RedisCallAssertionsTestcase(BaseTestcaseConfig[Any]):
    async def test_batch_assert_called_once_with(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(list=ListSub(queue, batch=True))
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish_batch({"n": 1}, {"n": 2}, list=queue)

            await m.assert_called_once_with([{"n": 1}, {"n": 2}])

            # A batch has one header set per message, so there is no single answer
            with pytest.raises(SetupError, match="received a batch"):
                await m.assert_called_once_with(headers={"key": "value"})

            with pytest.raises(SetupError, match=r"received a batch.*list"):
                await m.assert_called_once_with(list=queue)

    async def test_stream_batch_assert_called_once_with(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(stream=StreamSub(queue, batch=True))
        async def m(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", stream=queue)

            await m.assert_called_once_with(["hello"])

            with pytest.raises(SetupError, match=r"received a batch.*stream"):
                await m.assert_called_once_with(stream=queue)

    @pytest.mark.parametrize(
        "kind",
        (
            pytest.param("channel", id="channel"),
            pytest.param("list", id="list"),
            pytest.param("stream", id="stream"),
        ),
    )
    async def test_assertions_take_the_redis_fields(self, queue: str, kind: str) -> None:
        broker = self.get_broker()

        destination: dict[str, Any] = {kind: queue}

        @broker.subscriber(**destination)
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", **destination)

            await handle.assert_called_once_with("hello", **{kind: queue})
            await handle.assert_called_with(**{kind: queue})
            await handle.assert_any_call(**{kind: queue})

            with pytest.raises(
                AssertionError,
                match=f"{kind}: expected 'other', got '{queue}'",
            ):
                await handle.assert_called_once_with("hello", **{kind: "other"})

    async def test_pattern_assertions_take_the_delivered_channel(
        self,
        queue: str,
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(f"{queue}.{{name}}")
        async def handle(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", f"{queue}.john")

            await handle.assert_called_once_with("hello", channel=f"{queue}.john")

    @pytest.mark.parametrize(
        "kind",
        (
            pytest.param("channel", id="channel"),
            pytest.param("list", id="list"),
            pytest.param("stream", id="stream"),
        ),
    )
    async def test_publisher_assertions_take_the_redis_fields(
        self,
        queue: str,
        kind: str,
    ) -> None:
        broker = self.get_broker()

        destination: dict[str, Any] = {kind: queue + "2"}
        publisher = broker.publisher(**destination)

        @broker.subscriber(queue)
        async def handle(msg: Any) -> None:
            await publisher.publish("response")

        async with self.patch_broker(broker) as br:
            await br.publish("hello", queue)

            await publisher.assert_called_once_with("response", **{kind: queue + "2"})
            await publisher.assert_called_with(**{kind: queue + "2"})
            await publisher.assert_any_call(**{kind: queue + "2"})

    async def test_unnamed_publishers_record_only_their_own_calls(
        self, queue: str
    ) -> None:
        broker = self.get_broker()
        first = broker.publisher(channel="")
        second = broker.publisher(channel="")

        @broker.subscriber(queue)
        async def handler(body: str) -> str:
            return body.upper()

        async with self.patch_broker(broker) as br:
            await br.publish("direct", queue)
            await first.publish("one", channel=queue, headers={"custom": "value"})
            response = await second.request("two", channel=queue)

            assert await response.decode() == "TWO"
            assert handler.mock.call_args_list == [
                call("direct"),
                call("one"),
                call("two"),
            ]
            await first.assert_called_once_with(
                "one", channel=queue, headers={"custom": "value"}
            )
            await second.assert_called_once_with("two", channel=queue)

    async def test_unnamed_batch_publisher_records_the_list(self, queue: str) -> None:
        broker = self.get_broker()
        publisher = broker.publisher(list=ListSub("", batch=True))

        @broker.subscriber(list=queue)
        async def handler(body: str) -> None: ...

        async with self.patch_broker(broker):
            await publisher.publish("one", "two", list=queue)

            assert handler.mock.call_args_list == [call("one"), call("two")]
            await publisher.assert_called_once_with(["one", "two"])

    async def test_redis_fields_refuse_another_kind(self, queue: str) -> None:
        broker = self.get_broker()

        @broker.subscriber(queue)
        async def from_channel(msg: Any) -> None: ...

        @broker.subscriber(stream=queue)
        async def from_stream(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish("hello", channel=queue)
            await br.publish("hello", stream=queue)

            with pytest.raises(SetupError, match="`list` was asked of a pub/sub message"):
                await from_channel.assert_called_once_with("hello", list=queue)

            with pytest.raises(
                SetupError, match="`channel` was asked of a stream message"
            ):
                await from_stream.assert_called_once_with("hello", channel=queue)

    @require_aiopika
    async def test_redis_fields_refuse_another_brokers_message(self, queue: str) -> None:
        from faststream.rabbit import RabbitBroker, TestRabbitBroker  # ruff: ignore[import-outside-top-level]

        broker = self.get_broker()
        rabbit = RabbitBroker()

        # The first decorator decides the wrapper class: Redis's here
        @broker.subscriber(queue)
        async def handle(msg: Any) -> None: ...

        _ = rabbit.subscriber(queue)(handle)

        async with self.patch_broker(broker), TestRabbitBroker(rabbit):
            await rabbit.publish("hello", queue)

            await handle.assert_called_once_with("hello")

            with pytest.raises(SetupError, match="`channel` is a Redis field"):
                await handle.assert_called_once_with("hello", channel=queue)
