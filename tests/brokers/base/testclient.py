import asyncio
import gc
import json
from abc import ABC, abstractmethod
from typing import Any, Generic, TypeVar
from unittest.mock import Mock

import anyio
import pytest
from dirty_equals import IsPartialDict
from pydantic import BaseModel

from faststream import Context, Depends
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import SetupError
from tests.tools import spy_decorator

from .consume import BrokerConsumeTestcase
from .publish import BrokerPublishTestcase


class BodyModel(BaseModel):
    name: str
    age: int


class BrokerTestclientTestcase(BrokerPublishTestcase, BrokerConsumeTestcase):
    @abstractmethod
    def get_fake_producer_class(self) -> type:
        raise NotImplementedError

    @pytest.mark.asyncio()
    async def test_correct_clean_fake_subscribers(self) -> None:
        broker = self.get_broker()

        @broker.subscriber("test")
        async def handler1(msg: Any) -> None: ...

        # protect publishers from gc
        pub1 = broker.publisher("test2")  # ruff: ignore[unused-variable]
        pub2 = broker.publisher("test")  # ruff: ignore[unused-variable]

        assert len(broker.subscribers) == 1, len(broker.subscribers)

        test_client = self.patch_broker(broker)
        async with test_client as br:
            assert len(br.subscribers) == 2, len(broker.subscribers)

        gc.collect()
        assert len(broker.subscribers) == 1, len(broker.subscribers)

    @pytest.mark.asyncio()
    async def test_fake_subscribers_deregistered_without_gc(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2990.

        A second TestBroker must not reuse a fake left behind by the first.
        """
        broker = self.get_broker()

        @broker.subscriber("test")
        async def handler(msg: Any) -> None: ...

        pub = broker.publisher("test2")  # ruff: ignore[unused-variable]

        async with self.patch_broker(broker):
            pass

        # No gc.collect() before this line: the leftover fake stayed weakly reachable
        # until the next collection, which is exactly what hid the bug.
        assert len(broker.subscribers) == 1, len(broker.subscribers)

        second_client: Any = self.patch_broker(broker)
        async with second_client as br:
            # This client owns its own fake, so the collector cannot take it away
            # mid-test and leave `publish()` raising `SubscriberNotFound`.
            assert len(second_client._fake_subscribers) == 1
            gc.collect()
            assert len(br.subscribers) == 2, len(br.subscribers)

    @pytest.mark.asyncio()
    async def test_broker_dependencies_from_a_generator_reach_every_subscriber(
        self, queue: str, mock: Mock
    ) -> None:
        broker = self.get_broker(
            apply_types=True,
            dependencies=(Depends(dep) for dep in (mock,)),
        )

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def first(msg: Any) -> None: ...

        args2, kwargs2 = self.get_subscriber_params(queue + "2")

        @broker.subscriber(*args2, **kwargs2)
        async def second(msg: Any) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("hello", queue)
            await br.publish("hello", queue + "2")

        assert mock.call_count == 2

    @pytest.mark.asyncio()
    async def test_subscriber_mock(self, queue: str) -> None:
        test_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> None:
            pass

        async with self.patch_broker(test_broker) as br:
            await br.start()
            await br.publish("hello", queue)
            m.mock.assert_called_once_with("hello")

    @pytest.mark.asyncio()
    async def test_publisher_mock(self, queue: str) -> None:
        test_broker = self.get_broker()

        publisher = test_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @publisher
        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> str:
            return "response"

        async with self.patch_broker(test_broker) as br:
            await br.start()
            await br.publish("hello", queue)
            publisher.mock.assert_called_with("response")

    @pytest.mark.asyncio()
    async def test_publisher_with_subscriber__mock(self, queue: str) -> None:
        test_broker = self.get_broker()

        publisher = test_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @publisher
        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> str:
            return "response"

        args2, kwargs2 = self.get_subscriber_params(queue + "resp")

        @test_broker.subscriber(*args2, **kwargs2)
        async def handler_response(msg: Any) -> None: ...

        async with self.patch_broker(test_broker) as br:
            await br.start()

            assert len(br.subscribers) == 2

            await br.publish("hello", queue)
            publisher.mock.assert_called_with("response")
            handler_response.mock.assert_called_once_with("response")

    @pytest.mark.asyncio()
    async def test_manual_publisher_mock(self, queue: str) -> None:
        test_broker = self.get_broker()

        publisher = test_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> None:
            await publisher.publish("response")

        async with self.patch_broker(test_broker) as br:
            await br.start()
            await br.publish("hello", queue)
            publisher.mock.assert_called_with("response")

    @pytest.mark.asyncio()
    async def test_exception_raises(self, queue: str) -> None:
        test_broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> Any:  # pragma: no cover
            raise ValueError

        async with self.patch_broker(test_broker) as br:
            await br.start()

            with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
                await br.publish("hello", queue)

    @pytest.mark.asyncio()
    async def test_parser_exception_raises(self, queue: str) -> None:
        test_broker = self.get_broker()

        def parser(msg: Any) -> Any:
            raise ValueError

        args, kwargs = self.get_subscriber_params(queue, parser=parser)

        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> None:  # pragma: no cover
            pass

        async with self.patch_broker(test_broker) as br:
            await br.start()

            with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
                await br.publish("hello", queue)

    @pytest.mark.asyncio()
    async def test_broker_gets_patched_attrs_within_cm(
        self, fake_producer_cls: Any
    ) -> None:
        test_broker = self.get_broker()

        async with test_broker:
            await test_broker.start()

            old_producer = test_broker._producer

            async with self.patch_broker(test_broker) as br:
                assert isinstance(br.start, Mock)
                assert isinstance(br._connect, Mock)
                assert isinstance(br.stop, Mock)
                assert isinstance(br._producer, fake_producer_cls)

            assert not isinstance(br.start, Mock)
            assert not isinstance(br._connect, Mock)
            assert not isinstance(br.stop, Mock)
            assert br._connection is not None
            assert br._producer == old_producer

    @pytest.mark.asyncio()
    async def test_broker_with_real_doesnt_get_patched(self) -> None:
        test_broker = self.get_broker()

        async with test_broker:
            await test_broker.start()

            async with self.patch_broker(test_broker, with_real=True) as br:
                assert not isinstance(br.start, Mock)
                assert not isinstance(br._connect, Mock)
                assert not isinstance(br.stop, Mock)
                assert br._connection is not None
                assert br._producer is not None

    @pytest.mark.asyncio()
    async def test_broker_with_real_patches_publishers_and_subscribers(
        self,
        queue: str,
    ) -> None:
        test_broker = self.get_broker()

        publisher = test_broker.publisher(f"{queue}1")

        args, kwargs = self.get_subscriber_params(queue)

        @test_broker.subscriber(*args, **kwargs)
        async def m(msg: Any) -> None:
            await publisher.publish(f"response: {msg}")

        async with self.patch_broker(test_broker, with_real=True) as br:
            await br.publish("hello", queue)
            await m.wait_call(self.timeout)
            m.mock.assert_called_once_with("hello")

            with anyio.fail_after(self.timeout):
                while not publisher.mock.called:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(0.1)

                publisher.mock.assert_called_once_with("response: hello")

    @pytest.mark.connected()
    @pytest.mark.asyncio()
    async def test_broker_with_real_stops_fake_subscribers(self, queue: str) -> None:
        test_broker = self.get_broker()

        publisher = test_broker.publisher(queue)  # ruff: ignore[unused-variable]

        test_client: Any = self.patch_broker(test_broker, with_real=True)
        async with test_client:
            (fake,) = test_client._fake_subscribers
            fake.stop = spy_decorator(fake.stop)

        # A fake left running stays in its consumer group and blocks later members
        fake.stop.mock.assert_awaited_once()

    @pytest.mark.asyncio()
    async def test_publisher_response_with_model(self, queue: str) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2578."""

        class ModelA(BaseModel):
            param1: int

        class ModelB(BaseModel):
            param2: int

        test_broker = self.get_broker(apply_types=True)

        publisher = test_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @test_broker.subscriber(*args, **kwargs)
        @publisher
        async def m(msg: ModelA) -> ModelB:
            return ModelB(param2=msg.param1)

        async with self.patch_broker(test_broker) as br:
            # test publish with response
            await br.publish(ModelA(param1=1), queue)

            # test request
            data = await br.request(ModelA(param1=1), queue)
            assert json.loads(data.body) == {"param2": 1}, data.body

    async def test_publisher_assert_called_once_with(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)

        publisher2 = broker.publisher(queue + "2")

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle() -> None:
            await publisher2.publish(
                BodyModel(name="John", age=19),
                headers={"key": "value"},
                correlation_id="cid",
            )

        args2, kwargs2 = self.get_subscriber_params(queue + "2")

        @broker.subscriber(*args2, **kwargs2)
        async def handle2(body: BodyModel) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()
            await broker.publish("", queue)

            # The publisher answers with what its subscriber received
            await publisher2.assert_called_once_with(
                {"name": "John", "age": 19},
                headers={"key": "value"},
                correlation_id="cid",
            )
            await publisher2.assert_called_once_with(BodyModel(name="John", age=19))

            with pytest.raises(AssertionError, match=r"(?s)body:.*headers:"):
                await publisher2.assert_called_once_with(
                    {"city": "Moscow"},
                    headers={"key": "other"},
                )

        # The publisher of a real subscriber leaves the test broker with it
        with pytest.raises(SetupError, match="is not under a test broker"):
            publisher2.mock.assert_not_called()

    async def test_mock_is_only_available_under_test_broker(self, queue: str) -> None:
        broker = self.get_broker()

        publisher = broker.publisher(queue + "2")

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle() -> None: ...

        with pytest.raises(SetupError, match="`handle` is not under a test broker"):
            handle.mock.assert_not_called()

        with pytest.raises(SetupError, match="is not under a test broker"):
            publisher.mock.assert_not_called()

        with pytest.raises(SetupError, match="`handle` is not under a test broker"):
            await handle.assert_called_once_with()

        with pytest.raises(SetupError, match="`handle` is not under a test broker"):
            await handle.assert_called_with()

        with pytest.raises(SetupError, match="`handle` is not under a test broker"):
            await handle.assert_any_call()

        async with self.patch_broker(broker):
            handle.mock.assert_not_called()
            publisher.mock.assert_not_called()

        # Leaving the test broker takes the mock away again
        with pytest.raises(SetupError, match="`handle` is not under a test broker"):
            handle.mock.assert_not_called()

    async def test_subscriber_assertion_checks_body_fields_and_context(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle(body: BodyModel) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()
            await broker.publish(
                BodyModel(name="John", age=19),
                queue,
                headers={"key": "value"},
                correlation_id="cid",
            )

            # Headers match as a subset: the framework adds its own beside `key`
            await handle.assert_called_once_with(
                {"name": "John", "age": 19},
                headers={"key": "value"},
                correlation_id="cid",
                context={"broker": broker, "message.correlation_id": "cid"},
            )
            await handle.assert_called_once_with(BodyModel(name="John", age=19))
            await handle.assert_called_once_with(IsPartialDict(name="John"))

            # Every mismatch is reported at once, not just the first one
            with pytest.raises(AssertionError, match=r"(?s)body:.*headers:"):
                await handle.assert_called_once_with(
                    {"city": "Moscow"},
                    headers={"key": "other"},
                )

    async def test_subscriber_assert_called_with_reads_the_last_call(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle(body: BodyModel) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()
            await broker.publish(
                BodyModel(name="John", age=19), queue, headers={"n": "1"}
            )
            await broker.publish(
                BodyModel(name="Jane", age=20), queue, headers={"n": "2"}
            )

            await handle.assert_called_with(
                {"name": "Jane", "age": 20}, headers={"n": "2"}
            )

            with pytest.raises(AssertionError, match=r"(?s)body:.*headers:"):
                await handle.assert_called_with(
                    {"name": "John", "age": 19},
                    headers={"n": "1"},
                )

            # The count is still the mock's business
            with pytest.raises(AssertionError, match="Called 2 times"):
                await handle.assert_called_once_with({"name": "Jane", "age": 20})

    async def test_subscriber_assert_any_call_searches_every_call(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle(body: BodyModel) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()
            await broker.publish(
                BodyModel(name="John", age=19), queue, headers={"n": "1"}
            )
            await broker.publish(
                BodyModel(name="Jane", age=20), queue, headers={"n": "2"}
            )

            await handle.assert_any_call({"name": "John", "age": 19}, headers={"n": "1"})
            await handle.assert_any_call({"name": "Jane", "age": 20}, headers={"n": "2"})

            # Every recorded call is listed with its own mismatches
            with pytest.raises(
                AssertionError,
                match=r"(?s)call 1:.*body:.*headers:.*call 2:.*body:.*headers:",
            ):
                await handle.assert_any_call({"city": "Moscow"}, headers={"n": "3"})

    async def test_assertions_fail_on_an_endpoint_nobody_called(self, queue: str) -> None:
        broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle() -> None: ...

        async with self.patch_broker(broker) as br:
            await br.start()

            for assertion in (
                handle.assert_called_once_with,
                handle.assert_called_with,
                handle.assert_any_call,
            ):
                with pytest.raises(AssertionError, match="`handle` was not called"):
                    await assertion("hello")

    async def test_publisher_assertions_share_the_recorded_calls(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)

        publisher = broker.publisher(queue + "2")

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle() -> None:
            await publisher.publish(BodyModel(name="John", age=19), correlation_id="1")
            await publisher.publish(BodyModel(name="Jane", age=20), correlation_id="2")

        async with self.patch_broker(broker) as br:
            await br.start()
            await broker.publish("", queue)

            await publisher.assert_called_with(
                {"name": "Jane", "age": 20}, correlation_id="2"
            )
            await publisher.assert_any_call(
                {"name": "John", "age": 19}, correlation_id="1"
            )

            with pytest.raises(AssertionError, match="Called 2 times"):
                await publisher.assert_called_once_with({"name": "Jane", "age": 20})


_RecordT = TypeVar("_RecordT")


@pytest.mark.asyncio()
class KafkaTombstoneTestclientTestcase(BrokerTestclientTestcase, ABC, Generic[_RecordT]):
    tombstone: bytes
    kafka_response: type[Any]

    @abstractmethod
    def _raw_key_value(self, record: _RecordT) -> tuple[bytes | None, bytes | None]:
        raise NotImplementedError

    async def test_broker_publish_tombstone(
        self,
        queue: str,
        mock: Mock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(raw: Any = Context("message")) -> None:
            mock(self._raw_key_value(raw.raw_message))

        async with self.patch_broker(broker) as test:
            await test.publish(self.tombstone, queue, key=b"delete")

        mock.assert_called_once_with((b"delete", None))

    @pytest.mark.parametrize(
        ("key", "expected"),
        (
            pytest.param(None, b"default", id="default-key"),
            pytest.param(b"", b"", id="empty-key"),
        ),
    )
    async def test_publisher_publish_tombstone(
        self, queue: str, mock: Mock, key: bytes | None, expected: bytes
    ) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(raw: Any = Context("message")) -> None:
            mock(self._raw_key_value(raw.raw_message))

        publisher = broker.publisher(queue, key=b"default")
        async with self.patch_broker(broker):
            await publisher.publish(self.tombstone, key=key)

        mock.assert_called_once_with((expected, None))

    @pytest.mark.parametrize(
        ("key", "expected_key"),
        (
            pytest.param(None, b"default", id="default-key"),
            pytest.param(b"", b"", id="empty-key"),
        ),
    )
    async def test_publish_with_decorated_publisher_tombstone(
        self, queue: str, mock: Mock, key: bytes | None, expected_key: bytes
    ) -> None:
        broker = self.get_broker(apply_types=True)
        output_queue = f"{queue}-output"

        args, kwargs = self.get_subscriber_params(queue)
        output_args, output_kwargs = self.get_subscriber_params(output_queue)

        @broker.subscriber(*output_args, **output_kwargs)
        async def receive(raw: Any = Context("message")) -> None:
            mock(self._raw_key_value(raw.raw_message))

        @broker.publisher(output_queue, key=b"default")
        @broker.subscriber(*args, **kwargs)
        async def reply() -> Any:
            return self.kafka_response(self.tombstone, key=key)

        async with self.patch_broker(broker) as test:
            await test.publish(b"input", queue)

        mock.assert_called_once_with((expected_key, None))

    async def test_publish_batch_with_decorated_publisher_tombstone(
        self,
        queue: str,
        mock: Mock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        output_queue = f"{queue}-output"

        args, kwargs = self.get_subscriber_params(queue)
        output_args, output_kwargs = self.get_subscriber_params(output_queue)

        @broker.subscriber(*output_args, **output_kwargs)
        async def receive(raw: Any = Context("message")) -> None:
            mock(self._raw_key_value(raw.raw_message))

        @broker.publisher(output_queue, key=b"default")
        @broker.subscriber(*args, **kwargs)
        async def reply() -> Any:
            return self.kafka_response(self.tombstone, key=b"key")

        async with self.patch_broker(broker) as test:
            await test.publish_batch(b"input", topic=queue)

        mock.assert_called_once_with((b"key", None))

    async def test_request_with_decorated_publisher_tombstone(
        self,
        queue: str,
        mock: Mock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        output_queue = f"{queue}-output"

        args, kwargs = self.get_subscriber_params(queue)
        output_args, output_kwargs = self.get_subscriber_params(output_queue)

        @broker.subscriber(*output_args, **output_kwargs)
        async def receive(raw: Any = Context("message")) -> None:
            mock(self._raw_key_value(raw.raw_message))

        @broker.publisher(output_queue, key=b"default")
        @broker.subscriber(*args, **kwargs)
        async def reply() -> Any:
            return self.kafka_response(self.tombstone, key=b"key")

        async with self.patch_broker(broker) as test:
            response = await test.request(b"input", queue)

            assert self._raw_key_value(response.raw_message) == (b"key", None)
        mock.assert_called_once_with((b"key", None))

    @pytest.mark.parametrize(
        "from_handler",
        (
            pytest.param(False, id="direct"),
            pytest.param(True, id="response"),
        ),
    )
    async def test_batch_publisher_preserves_empty_key(
        self, queue: str, mock: Mock, from_handler: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, batch=True, key=b"default", partition=0)

        args, kwargs = self.get_subscriber_params(queue)
        source_args, source_kwargs = self.get_subscriber_params(f"{queue}-source")

        @broker.subscriber(*args, **kwargs)
        async def destination(msg: Any = Context("message")) -> None:
            mock(self._raw_key_value(msg.raw_message))

        @broker.subscriber(*source_args, **source_kwargs)
        @publisher
        async def source() -> Any:
            return self.kafka_response(self.tombstone, key=b"")

        async with self.patch_broker(broker) as test:
            if from_handler:
                await test.publish(b"start", queue + "-source")
            else:
                await publisher.publish(self.tombstone, key=b"")

        mock.assert_called_once_with((b"", None))

    async def test_rejects_keyless_and_unpinned_tombstones(
        self, queue: str, mock: Mock
    ) -> None:
        broker = self.get_broker()

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def receive() -> None:
            mock()

        async with self.patch_broker(broker) as test:
            with pytest.raises(ValueError, match="requires a key"):
                await test.publish(self.tombstone, queue)
            with pytest.raises(ValueError, match="requires a key"):
                await test.publish_batch(
                    b"keep", self.tombstone, topic=queue, partition=0
                )
            with pytest.raises(ValueError, match="require an explicit partition"):
                await test.publish_batch(b"keep", self.tombstone, topic=queue)

        mock.assert_not_called()

    async def test_rejects_tombstones_with_batch_codec(
        self, queue: str, mock: Mock
    ) -> None:
        class BatchCodec(DefaultCodec):
            async def encode_batch(self, *_: Any) -> Any:
                pytest.fail("A batch with a tombstone must be rejected before encoding")

            async def decode_batch(self, *_: Any) -> Any:
                pytest.fail("A rejected batch cannot reach the decoder")

        broker = self.get_broker(codec=BatchCodec())
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def receive() -> None:
            mock()

        async with self.patch_broker(broker) as test:
            with pytest.raises(ValueError, match="BatchCodecProto"):
                await test.publish_batch(
                    b"keep",
                    self.kafka_response(self.tombstone, key=b"key"),
                    topic=queue,
                    partition=0,
                )

        mock.assert_not_called()
