import asyncio
from abc import abstractmethod
from collections.abc import Callable
from contextlib import suppress
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, Mock

import anyio
import pytest
from pydantic import BaseModel

from faststream import BaseMiddleware, Context, FastStream, Response, TestApp
from faststream._internal._compat import dump_json, model_to_json
from faststream._internal.parser import DefaultCodec
from faststream.context import ContextRepo
from faststream.exceptions import SubscriberNotFound

from .basic import BaseTestcaseConfig


class SimpleModel(BaseModel):
    r: str


@dataclass
class SimpleDataclass:
    r: str


now = datetime.now(timezone.utc)

parametrized = (
    pytest.param(
        "hello",
        str,
        "hello",
        id="str->str",
    ),
    pytest.param(
        b"hello",
        bytes,
        b"hello",
        id="bytes->bytes",
    ),
    pytest.param(
        1,
        int,
        1,
        id="int->int",
    ),
    pytest.param(
        1.0,
        float,
        1.0,
        id="float->float",
    ),
    pytest.param(
        1,
        float,
        1.0,
        id="int->float",
    ),
    pytest.param(
        False,
        bool,
        False,
        id="bool->bool",
    ),
    pytest.param(
        {"m": 1},
        dict[str, int],
        {"m": 1},
        id="dict->dict",
    ),
    pytest.param(
        [1, 2, 3],
        list[int],
        [1, 2, 3],
        id="list->list",
    ),
    pytest.param(
        now,
        datetime,
        now,
        id="datetime->datetime",
    ),
    pytest.param(
        dump_json(asdict(SimpleDataclass(r="hello!"))),
        SimpleDataclass,
        SimpleDataclass(r="hello!"),
        id="bytes->dataclass",
    ),
    pytest.param(
        SimpleDataclass(r="hello!"),
        SimpleDataclass,
        SimpleDataclass(r="hello!"),
        id="dataclass->dataclass",
    ),
    pytest.param(
        SimpleDataclass(r="hello!"),
        dict,
        {"r": "hello!"},
        id="dataclass->dict",
    ),
    pytest.param(
        {"r": "hello!"},
        SimpleDataclass,
        SimpleDataclass(r="hello!"),
        id="dict->dataclass",
    ),
)


@pytest.mark.asyncio()
class KafkaTombstonePublishTestcase(BaseTestcaseConfig[Any]):
    tombstone: bytes
    kafka_response: type[Any]

    @staticmethod
    @abstractmethod
    def get_raw_record(record: Any) -> tuple[bytes | None, bytes | None, int]:
        """Read native key, value and partition on Kafka and Confluent."""
        raise NotImplementedError

    @pytest.mark.connected()
    async def test_publish_keyed_none_sends_a_real_tombstone(self, queue: str) -> None:
        broker = self.get_broker(apply_types=True)
        records: asyncio.Queue[tuple[bytes | None, bytes | None, int]] = asyncio.Queue()
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(msg: Any = Context("message")) -> None:
            records.put_nowait(self.get_raw_record(msg.raw_message))

        async with broker as br:
            await br.start()
            await br.publish(None, queue, key=b"delete", partition=0)
            actual = await asyncio.wait_for(records.get(), timeout=self.timeout)

        assert actual == (b"delete", None, 0)

    @pytest.mark.connected()
    async def test_publish_explicit_marker_sends_a_real_tombstone(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)
        records: asyncio.Queue[tuple[bytes | None, bytes | None, int]] = asyncio.Queue()
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(msg: Any = Context("message")) -> None:
            records.put_nowait(self.get_raw_record(msg.raw_message))

        async with broker as br:
            await br.start()
            await br.publish(self.tombstone, queue, key=b"delete", partition=0)
            actual = await asyncio.wait_for(records.get(), timeout=self.timeout)

        assert actual == (b"delete", None, 0)

    @pytest.mark.connected()
    async def test_publish_batch_sends_mixed_tombstones_to_partition(
        self, queue: str
    ) -> None:
        broker = self.get_broker(apply_types=True)
        records: asyncio.Queue[tuple[bytes | None, bytes | None, int]] = asyncio.Queue()
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(msg: Any = Context("message")) -> None:
            records.put_nowait(self.get_raw_record(msg.raw_message))

        async with broker as br:
            await br.start()
            await br.publish_batch(
                self.kafka_response(None, key=b"keep"),
                self.kafka_response(self.tombstone, key=b"delete"),
                self.kafka_response(b"", key=b"empty"),
                self.kafka_response(b"null", key=b"json"),
                topic=queue,
                partition=0,
            )
            actual = [
                await asyncio.wait_for(records.get(), timeout=self.timeout)
                for _ in range(4)
            ]

        assert actual == [
            (b"keep", b"", 0),
            (b"delete", None, 0),
            (b"empty", b"", 0),
            (b"json", b"null", 0),
        ]

    async def test_broker_publish_tombstone(
        self,
        queue: str,
        mock: Mock,
    ) -> None:
        broker = self.get_broker(apply_types=True)
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handler(raw: Any = Context("message")) -> None:
            mock(self.get_raw_record(raw.raw_message)[:2])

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
            mock(self.get_raw_record(raw.raw_message)[:2])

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
            mock(self.get_raw_record(raw.raw_message)[:2])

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
            mock(self.get_raw_record(raw.raw_message)[:2])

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
            mock(self.get_raw_record(raw.raw_message)[:2])

        @broker.publisher(output_queue, key=b"default")
        @broker.subscriber(*args, **kwargs)
        async def reply() -> Any:
            return self.kafka_response(self.tombstone, key=b"key")

        async with self.patch_broker(broker) as test:
            response = await test.request(b"input", queue)

            assert self.get_raw_record(response.raw_message)[:2] == (b"key", None)
        mock.assert_called_once_with((b"key", None))

    async def test_batch_publisher_preserves_empty_key(
        self, queue: str, mock: Mock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, batch=True, key=b"default", partition=0)
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def destination(msg: Any = Context("message")) -> None:
            mock(self.get_raw_record(msg.raw_message)[:2])

        async with self.patch_broker(broker):
            await publisher.publish(self.tombstone, key=b"")

        mock.assert_called_once_with((b"", None))

    async def test_broker_publish_preserves_batch_response_empty_key(
        self, queue: str, mock: Mock
    ) -> None:
        broker = self.get_broker(apply_types=True)
        publisher = broker.publisher(queue, batch=True, key=b"default", partition=0)

        args, kwargs = self.get_subscriber_params(queue)
        source_args, source_kwargs = self.get_subscriber_params(f"{queue}-source")

        @broker.subscriber(*args, **kwargs)
        async def destination(msg: Any = Context("message")) -> None:
            mock(self.get_raw_record(msg.raw_message)[:2])

        @broker.subscriber(*source_args, **source_kwargs)
        @publisher
        async def source() -> Any:
            return self.kafka_response(self.tombstone, key=b"")

        async with self.patch_broker(broker) as test:
            await test.publish(b"start", f"{queue}-source")

        mock.assert_called_once_with((b"", None))

    async def test_rejects_keyless_tombstones(self, queue: str, mock: Mock) -> None:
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
            with pytest.raises(ValueError, match="requires a key"):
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


class PublisherTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.asyncio()
    async def test_unwrap_dict(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def m(a: int, b: int) -> None:
            event.set()
            mock({"a": a, "b": b})

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish({"a": 1, "b": 1.0}, queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with(
            {
                "a": 1,
                "b": 1,
            },
        )

    @pytest.mark.asyncio()
    async def test_unwrap_list(
        self, mock: MagicMock, queue: str, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def m(a: int, b: int, *args: tuple[int, ...]) -> None:
            event.set()
            mock({"a": a, "b": b, "args": args})

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish([1, 2.0, 3.0, 4.0], queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with({"a": 1, "b": 2, "args": (3, 4)})

    @pytest.mark.asyncio()
    async def test_base_publisher(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        @pub_broker.publisher(queue + "resp")
        async def m() -> str:
            return ""

        args2, kwargs2 = self.get_subscriber_params(queue + "resp")

        @pub_broker.subscriber(*args2, **kwargs2)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        mock.assert_called_once_with("")

    @pytest.mark.asyncio()
    async def test_publisher_object(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        publisher = pub_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @publisher
        @pub_broker.subscriber(*args, **kwargs)
        async def m() -> str:
            return ""

        args, kwargs = self.get_subscriber_params(queue + "resp")

        @pub_broker.subscriber(*args, **kwargs)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_once_with("")

    @pytest.mark.asyncio()
    async def test_publish_manual(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        publisher = pub_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def m() -> None:
            await publisher.publish("")

        args2, kwargs2 = self.get_subscriber_params(queue + "resp")

        @pub_broker.subscriber(*args2, **kwargs2)
        async def resp(msg: Any) -> None:
            event.set()
            mock(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_once_with("")

    @pytest.mark.asyncio()
    async def test_multiple_publishers(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        event = anyio.Event()
        event2 = anyio.Event()

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.publisher(queue + "resp2")
        @pub_broker.subscriber(*args, **kwargs)
        @pub_broker.publisher(queue + "resp")
        async def m() -> str:
            return ""

        args2, kwargs2 = self.get_subscriber_params(queue + "resp")

        @pub_broker.subscriber(*args2, **kwargs2)
        async def resp(msg: Any) -> None:
            event.set()
            mock.resp1(msg)

        args3, kwargs3 = self.get_subscriber_params(queue + "resp2")

        @pub_broker.subscriber(*args3, **kwargs3)
        async def resp2(msg: Any) -> None:
            event2.set()
            mock.resp2(msg)

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        mock.resp1.assert_called_once_with("")
        mock.resp2.assert_called_once_with("")

    @pytest.mark.asyncio()
    async def test_reusable_publishers(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        consume = anyio.Event()
        consume2 = anyio.Event()

        pub = pub_broker.publisher(queue + "resp")

        args, kwargs = self.get_subscriber_params(queue)

        @pub
        @pub_broker.subscriber(*args, **kwargs)
        async def m() -> str:
            return ""

        args2, kwargs2 = self.get_subscriber_params(queue + "2")

        @pub
        @pub_broker.subscriber(*args2, **kwargs2)
        async def m2() -> str:
            return ""

        args3, kwargs3 = self.get_subscriber_params(queue + "resp")

        @pub_broker.subscriber(*args3, **kwargs3)
        async def resp() -> None:
            if not consume.is_set():
                consume.set()
            else:
                consume2.set()
            mock()

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(br.publish("", queue + "2")),
                    asyncio.create_task(consume.wait()),
                    asyncio.create_task(consume2.wait()),
                ),
                timeout=self.timeout,
            )

        assert mock.call_count == 2


class BrokerPublishTestcase(PublisherTestcase):
    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("message", "message_type", "expected_message"),
        (
            *parametrized,
            pytest.param(
                model_to_json(SimpleModel(r="hello!")).encode(),
                SimpleModel,
                SimpleModel(r="hello!"),
                id="bytes->model",
            ),
            pytest.param(
                SimpleModel(r="hello!"),
                SimpleModel,
                SimpleModel(r="hello!"),
                id="model->model",
            ),
            pytest.param(
                SimpleModel(r="hello!"),
                dict,
                {"r": "hello!"},
                id="model->dict",
            ),
            pytest.param(
                {"r": "hello!"},
                SimpleModel,
                SimpleModel(r="hello!"),
                id="dict->model",
            ),
        ),
    )
    async def test_serialize(
        self,
        queue: str,
        message: Any,
        message_type: Any,
        expected_message: Any,
        mock: MagicMock,
        event: asyncio.Event,
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def handler(m: message_type) -> None:
            event.set()
            mock(m)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(br.publish(message, queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with(expected_message)

    @pytest.mark.asyncio()
    async def test_response(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        @pub_broker.publisher(queue + "1")
        async def m() -> Any:
            return Response(1, headers={"custom": "1"}, correlation_id="1")

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        @pub_broker.subscriber(*args2, **kwargs2)
        async def m_next(msg: Any = Context("message")) -> None:
            event.set()
            mock(
                body=msg.body,
                headers=msg.headers["custom"],
                correlation_id=msg.correlation_id,
            )

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish(None, queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with(
            body=b"1",
            correlation_id="1",
            headers="1",
        )

    @pytest.mark.asyncio()
    async def test_custom_id_generator(
        self,
        queue: str,
        mock: MagicMock,
    ) -> None:
        event = asyncio.Event()

        pub_broker = self.get_broker(apply_types=True, id_generator=lambda: "custom-id")

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def handler(msg: Any = Context("message")) -> None:
            event.set()
            mock(correlation_id=msg.correlation_id)

        async with self.patch_broker(pub_broker) as br:
            await br.start()
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("hello", queue)),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with(correlation_id="custom-id")

    @pytest.mark.asyncio()
    async def test_reply_to(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue + "reply")

        @pub_broker.subscriber(*args, **kwargs)
        async def reply_handler(m: Any) -> None:
            event.set()
            mock(m)

        args2, kwargs2 = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args2, **kwargs2)
        async def handler(m: Any) -> Any:
            return m

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(
                        br.publish("Hello!", queue, reply_to=queue + "reply"),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with("Hello!")

    @pytest.mark.asyncio()
    async def test_no_reply(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        class Mid(BaseMiddleware):
            async def after_processed(self, *args: Any, **kwargs: Any) -> Any:
                event.set()

                return await super().after_processed(*args, **kwargs)

        pub_broker = self.get_broker(apply_types=True)
        pub_broker.add_middleware(Mid)

        args, kwargs = self.get_subscriber_params(queue + "reply")

        @pub_broker.subscriber(*args, **kwargs)
        async def reply_handler(m: Any) -> None:
            mock(m)

        args2, kwargs2 = self.get_subscriber_params(queue, no_reply=True)

        @pub_broker.subscriber(*args2, **kwargs2)
        async def handler(m: Any) -> Any:
            return m

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            await asyncio.wait(
                (
                    asyncio.create_task(
                        br.publish("Hello!", queue, reply_to=queue + "reply"),
                    ),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        assert not mock.called

    @pytest.mark.asyncio()
    async def test_publisher_after_connect(self, queue: str) -> None:
        async with self.patch_broker(self.get_broker()) as br:
            # Should pass without error
            # suppress TestClient error due where is no suitable subscriber
            with suppress(SubscriberNotFound):
                await br.publisher(queue).publish(None)

    @pytest.mark.asyncio()
    async def test_publisher_after_start(
        self, queue: str, mock: MagicMock, event: asyncio.Event
    ) -> None:
        pub_broker = self.get_broker(apply_types=True)

        args, kwargs = self.get_subscriber_params(queue)

        @pub_broker.subscriber(*args, **kwargs)
        async def handler(m: Any) -> None:
            event.set()
            mock(m)

        async with self.patch_broker(pub_broker) as br:
            await br.start()

            pub = br.publisher(queue)

            await asyncio.wait(
                (
                    asyncio.create_task(pub.publish("Hello!")),
                    asyncio.create_task(event.wait()),
                ),
                timeout=self.timeout,
            )

        mock.assert_called_with("Hello!")

    @pytest.mark.asyncio()
    async def test_composition_context(
        self,
        queue: str,
        mock: MagicMock,
        mock2: MagicMock,
        event: asyncio.Event,
        event2: asyncio.Event,
    ) -> None:
        broker = self.get_broker(
            apply_types=True,
            context=ContextRepo({"broker_var": "BROKER 1"}),
        )
        broker2 = self.get_broker(
            apply_types=True,
            context=ContextRepo({"broker_var": "BROKER 2"}),
        )

        app = FastStream(broker, broker2, context=ContextRepo({"app_var": "APP"}))

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        async def handle(app_var: Any = Context(), broker_var: Any = Context()) -> None:
            mock(app_var, broker_var)
            event.set()

        args2, kwargs2 = self.get_subscriber_params(queue + "2")

        @broker2.subscriber(*args2, **kwargs2)
        async def handle2(app_var: Any = Context(), broker_var: Any = Context()) -> None:
            mock2(app_var, broker_var)
            event2.set()

        async with (
            self.patch_broker(broker, broker2) as (br, br2),
            TestApp(app),
        ):
            await asyncio.wait(
                (
                    asyncio.create_task(br.publish("", queue)),
                    asyncio.create_task(br2.publish("", queue + "2")),
                    asyncio.create_task(event.wait()),
                    asyncio.create_task(event2.wait()),
                ),
                timeout=self.timeout,
            )

        assert event.is_set()
        assert event2.is_set()
        mock.assert_called_once_with("APP", "BROKER 1")
        mock2.assert_called_once_with("APP", "BROKER 2")


@pytest.mark.asyncio()
class KafkaTombstoneRoutingTestcase(BaseTestcaseConfig[Any]):
    topic_cls: type[Any]
    tombstone: bytes
    returns_batch_metadata: bool
    publish_message_cls: type[Any]

    @pytest.mark.parametrize(
        "no_confirm",
        (pytest.param(False, id="confirmed"), pytest.param(True, id="future")),
    )
    async def test_tombstone_batch_uses_key_routing(
        self, queue: str, no_confirm: bool
    ) -> None:
        broker = self.get_broker(apply_types=True)
        records: asyncio.Queue[tuple[bytes, bytes | None, int, int]] = asyncio.Queue()

        @broker.subscriber(
            self.topic_cls(queue, num_partitions=3),
            group_id=queue,
            auto_offset_reset="earliest",
        )
        async def handle(message: Any = Context("message")) -> None:
            raw = message.raw_message
            if callable(raw.key):
                records.put_nowait((
                    raw.key(),
                    raw.value(),
                    raw.partition(),
                    raw.offset(),
                ))
            else:
                records.put_nowait((raw.key, raw.value, raw.partition, raw.offset))

        keys = tuple(str(index).encode() for index in range(8))
        async with self.patch_broker(broker) as br:
            await br.start()
            for key in keys:
                await br.publish(b"before", queue, key=key)
            partitions = {}
            for _ in keys:
                key, _, partition, _ = await asyncio.wait_for(records.get(), self.timeout)
                partitions[key] = partition
            first = keys[0]
            other = next(key for key in keys if partitions[key] != partitions[first])
            metadata = await br.publish_batch(
                self.publish_message_cls(self.tombstone, key=first),
                self.publish_message_cls(b"after", key=other),
                topic=queue,
                no_confirm=no_confirm,
            )
            if self.returns_batch_metadata:
                assert isinstance(metadata, asyncio.Future) == no_confirm
            if isinstance(metadata, asyncio.Future):
                metadata = await asyncio.wait_for(metadata, self.timeout)
            received = {}
            for _ in range(2):
                key, value, partition, offset = await asyncio.wait_for(
                    records.get(), self.timeout
                )
                received[key] = (value, partition, offset)

        assert received[first][:2] == (None, partitions[first])
        assert received[other][:2] == (b"after", partitions[other])
        if self.returns_batch_metadata:
            assert metadata is not None
            assert (metadata.partition, metadata.offset) == received[first][1:]


publisher_key_cases = pytest.mark.parametrize(
    ("key", "expected"),
    (
        pytest.param(None, b"default", id="publisher-default"),
        pytest.param(b"", b"", id="empty-key"),
        pytest.param(b"custom", b"custom", id="custom-key"),
    ),
)


@pytest.mark.asyncio()
@publisher_key_cases
class KafkaPublisherKeyTestcase(BaseTestcaseConfig[Any]):
    response_class: Callable[..., Response]

    @pytest.mark.parametrize(
        "batch", (pytest.param(False, id="single"), pytest.param(True, id="batch"))
    )
    async def test_response_key_override(
        self, queue: str, key: bytes | None, expected: bytes, batch: bool
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3355."""
        broker = self.get_broker()

        @broker.subscriber(queue + "-input")
        @broker.publisher(queue, key=b"default", batch=batch)
        async def respond(body: str) -> Response:
            return self.response_class(body, key=key)

        @broker.subscriber(queue)
        async def receive(body: str) -> None:
            pass

        async with self.patch_broker(broker):
            await broker.publish("hello", queue + "-input")
            await receive.assert_called_once_with("hello", key=expected)

    async def test_request_key_override(
        self, queue: str, key: bytes | None, expected: bytes
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/3355."""
        broker = self.get_broker()
        publisher = broker.publisher(queue, key=b"default")

        @broker.subscriber(queue)
        async def receive(body: str) -> None:
            pass

        async with self.patch_broker(broker):
            await publisher.request("hello", key=key)
            await receive.assert_called_once_with("hello", key=expected)
