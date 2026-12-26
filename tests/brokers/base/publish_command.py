from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from typing import Any
from unittest.mock import MagicMock

import pytest

from faststream import BaseMiddleware, Context, Response
from faststream.response import ensure_response
from faststream.response.response import (
    BatchPublishCommand,
    PublishCommand,
)

from .basic import BaseTestcaseConfig


class LengthOnlyBatch(tuple[Any, ...]):
    def __bool__(self) -> bool:
        msg = "a batch uses the sequence length"
        raise AssertionError(msg)


class BasePublishCommandTestcase:
    publish_command_cls: type[PublishCommand]

    def test_simple_response(self) -> None:
        response = ensure_response(1)
        cmd = self.publish_command_cls.from_cmd(response.as_publish_command())
        assert cmd.body == 1

    def test_base_response_class(self) -> None:
        response = ensure_response(Response(body=1, headers={"1": 1}))
        cmd = self.publish_command_cls.from_cmd(response.as_publish_command())
        assert cmd.body == 1
        assert cmd.headers == {"1": 1}


class BatchPublishCommandTestcase(BasePublishCommandTestcase):
    publish_command_cls: type[BatchPublishCommand]

    @pytest.mark.parametrize(
        ("data", "expected_body"),
        (
            pytest.param(None, (), id="None Response"),
            pytest.param((), (), id="Empty Sequence"),
            pytest.param("123", ("123",), id="String Response"),
            pytest.param("", ("",), id="Empty String Response"),
            pytest.param(b"", (b"",), id="Empty Bytes Response"),
            pytest.param([1, 2, 3], (1, 2, 3), id="Sequence Data"),
            pytest.param(LengthOnlyBatch((1, 2)), (1, 2), id="length-only-sequence"),
            pytest.param(
                [0, 1, 2],
                (0, 1, 2),
                id="Sequence Data with False first element",
            ),
        ),
    )
    def test_batch_response(self, data: Any, expected_body: Any) -> None:
        response = ensure_response(data)
        cmd = self.publish_command_cls.from_cmd(
            response.as_publish_command(),
            batch=True,
        )
        assert cmd.batch_bodies == expected_body

    def test_batch_bodies_setter(self) -> None:
        response = ensure_response(None)
        cmd = self.publish_command_cls.from_cmd(
            response.as_publish_command(),
            batch=True,
        )
        cmd.batch_bodies = (1, 2, 3)

        assert cmd.batch_bodies == (1, 2, 3)
        assert cmd.body == 1
        assert cmd.extra_bodies == (2, 3)

    def test_batch_bodies_empty_setter(self) -> None:
        response = ensure_response((1, 2, 3))
        cmd = self.publish_command_cls.from_cmd(
            response.as_publish_command(),
            batch=True,
        )
        cmd.batch_bodies = ()

        assert cmd.batch_bodies == ()
        assert cmd.body is None
        assert cmd.extra_bodies == ()


TOMBSTONE_INPUT = object()
BODY_A, BODY_B, BODY_C = "body-A", "body-B", "body-C"


def reverse(bodies: Sequence[Any]) -> tuple[Any, ...]:
    return tuple(reversed(bodies))


def drop_first(bodies: Sequence[Any]) -> tuple[Any, ...]:
    return tuple(bodies[1:])


def keep(bodies: Sequence[Any]) -> tuple[Any, ...]:
    return tuple(bodies)


def dedup(bodies: Sequence[Any]) -> tuple[Any, ...]:
    return tuple(dict.fromkeys(bodies))


SHUFFLED = (
    (BODY_A, b"1"),
    (BODY_C, b"2"),
    (BODY_B, b"3"),
    (BODY_A, b"4"),
    (BODY_B, b"5"),
    (BODY_A, b"6"),
    (BODY_A, b"7"),
)

# (original (body, key) pairs, batch_bodies mutation, expected (body, key) pairs)
KEY_ALIGNMENT_CASES = (
    pytest.param(
        ((None, b"keep"), (TOMBSTONE_INPUT, b"delete")),
        keep,
        ((b"", b"keep"), (None, b"delete")),
        id="none-then-tombstone",
    ),
    pytest.param(
        ((TOMBSTONE_INPUT, b"delete"), (None, b"keep")),
        keep,
        ((None, b"delete"), (b"", b"keep")),
        id="tombstone-then-none",
    ),
    pytest.param(
        ((b"", b"keep"), (TOMBSTONE_INPUT, b"delete")),
        reverse,
        ((None, b"delete"), (b"", b"keep")),
        id="reversed-tombstone-and-empty-value",
    ),
    pytest.param(
        ((TOMBSTONE_INPUT, b"A"), (b"live", b"A"), (TOMBSTONE_INPUT, b"B")),
        reverse,
        ((None, b"B"), (b"live", b"A"), (None, b"A")),
        id="reversed-distinct-tombstones",
    ),
    pytest.param(
        ((None, b"empty"), (BODY_A, b"keep")),
        keep,
        ((b"", b"empty"), (BODY_A, b"keep")),
        id="none-first",
    ),
    pytest.param(
        ((BODY_A, b"keep"), (None, b"empty")),
        reverse,
        ((b"", b"empty"), (BODY_A, b"keep")),
        id="none-reordered-to-first",
    ),
    pytest.param(
        ((BODY_A, b"keep"), (None, b"empty")),
        lambda bodies: LengthOnlyBatch(reversed(bodies)),
        ((b"", b"empty"), (BODY_A, b"keep")),
        id="length-only-batch-reordered",
    ),
    pytest.param(
        ((BODY_A, b"key-A"), (BODY_B, b"key-B")),
        reverse,
        ((BODY_B, b"key-B"), (BODY_A, b"key-A")),
        id="reversed",
    ),
    pytest.param(
        ((BODY_A, b"key-A"), (BODY_B, b"key-B"), (BODY_C, b"key-C")),
        drop_first,
        ((BODY_B, b"key-B"), (BODY_C, b"key-C")),
        id="first-dropped",
    ),
    pytest.param(
        ((BODY_A, b"key-A"), (BODY_B, b"key-B"), (BODY_B, b"key-B")),
        keep,
        ((BODY_A, b"key-A"), (BODY_B, b"key-B"), (BODY_B, b"key-B")),
        id="untouched-with-duplicates",
    ),
    pytest.param(
        ((BODY_A, b"key-A"), (BODY_B, b"key-B"), (BODY_B, b"key-B")),
        reverse,
        ((BODY_B, b"key-B"), (BODY_B, b"key-B"), (BODY_A, b"key-A")),
        id="reversed-with-duplicates",
    ),
    pytest.param(
        ((BODY_A, b"key-1"), (BODY_A, b"key-2"), (BODY_B, b"key-3")),
        dedup,
        ((BODY_A, b"key-1"), (BODY_B, b"key-3")),
        id="deduplicated",
    ),
    pytest.param(
        ((BODY_A, None), (BODY_B, b"key-B"), (BODY_B, None)),
        reverse,
        ((BODY_B, b""), (BODY_B, b"key-B"), (BODY_A, b"")),
        id="reversed-with-duplicates-and-none-keys",
    ),
    pytest.param(SHUFFLED, keep, SHUFFLED, id="untouched-shuffled"),
    # Every pair below is one of the original ones, but identical bodies keep their
    # keys in the original relative order instead of being reversed along with them --
    # equal bodies are indistinguishable, so any of their keys is a valid match.
    pytest.param(
        SHUFFLED,
        reverse,
        (
            (BODY_A, b"1"),
            (BODY_A, b"4"),
            (BODY_B, b"3"),
            (BODY_A, b"6"),
            (BODY_B, b"5"),
            (BODY_C, b"2"),
            (BODY_A, b"7"),
        ),
        id="reversed-shuffled",
    ),
    pytest.param(
        SHUFFLED,
        drop_first,
        SHUFFLED[1:],
        id="first-dropped-shuffled",
        marks=pytest.mark.xfail(
            reason="Identical bodies can't be traced back to their keys once a body is removed, since keys are not unique.",
        ),
    ),
)


class BatchKeysTestcase(BaseTestcaseConfig[Any]):
    """Per-message keys must keep following their bodies when `batch_bodies` is replaced.

    Applies to Kafka-like brokers, where every batch element carries its own key.
    """

    publish_command_cls: type[BatchPublishCommand]
    publish_message_cls: type[Any]
    tombstone: bytes

    @staticmethod
    def get_message_key(raw_message: Any) -> bytes:
        key: bytes = raw_message.key
        return key

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        "repeated_index",
        (
            pytest.param(0, id="repeat-first"),
            pytest.param(1, id="repeat-second"),
        ),
    )
    async def test_publish_middleware_rejects_repeated_tombstone(
        self, queue: str, mock: MagicMock, repeated_index: int
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/pull/3388#discussion_r4689359756."""

        class RepeatingMiddleware(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                body = cmd.batch_bodies[repeated_index]
                cmd.batch_bodies = (body, body)
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(RepeatingMiddleware,))
        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)
        async def handler(_: Any) -> None:
            mock()

        async with self.patch_broker(broker) as br:
            with pytest.raises(ValueError, match="Cannot identify the Kafka tombstone"):
                await br.publish_batch(
                    self.publish_message_cls(self.tombstone, key=b"first"),
                    self.publish_message_cls(self.tombstone, key=b"second"),
                    topic=queue,
                    partition=0,
                )

        mock.assert_not_called()

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("pairs", "mutate", "expected"),
        KEY_ALIGNMENT_CASES,
    )
    async def test_publish_middleware_keeps_keys_aligned(
        self,
        queue: str,
        pairs: Any,
        mutate: Any,
        expected: Any,
    ) -> None:
        publish_command_cls = self.publish_command_cls

        class MutatingMiddleware(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                if isinstance(cmd, publish_command_cls):
                    cmd.batch_bodies = mutate(cmd.batch_bodies)
                return await call_next(cmd)

        broker = self.get_broker(apply_types=True, middlewares=(MutatingMiddleware,))
        args, kwargs = self.get_subscriber_params(queue, batch=True)
        received: list[Any] = []

        @broker.subscriber(*args, **kwargs)
        async def handler(msgs: Any, raw: Any = Context("message")) -> None:
            for msg, record in zip(msgs, raw.raw_message, strict=True):
                value = record.value() if callable(record.value) else record.value
                received.append((
                    None if value is None else msg,
                    self.get_message_key(record),
                ))

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish_batch(
                *(
                    self.publish_message_cls(
                        self.tombstone if body is TOMBSTONE_INPUT else body, key=key
                    )
                    for body, key in pairs
                ),
                topic=queue,
                partition=0,
            )
        unique_bodies = len({body for body, _ in expected}) == len(expected)
        if unique_bodies or any(body is TOMBSTONE_INPUT for body, _ in pairs):
            assert received == list(expected)
        else:
            assert [body for body, _ in received] == [body for body, _ in expected]
            assert Counter(received) == Counter(expected)

    @pytest.mark.asyncio()
    async def test_none_batch_bodies_follow_publish_entry_point(
        self, queue: str, mock: MagicMock
    ) -> None:
        class CaptureBodies(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                mock(cmd.batch_bodies)
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(CaptureBodies,))
        async with self.patch_broker(broker) as br:
            await br.publish(None, queue)

        mock.assert_called_once_with(())

    @pytest.mark.asyncio()
    async def test_none_batch_bodies_follow_publisher_entry_point(
        self, queue: str, mock: MagicMock
    ) -> None:
        class CaptureBodies(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                mock(cmd.batch_bodies)
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(CaptureBodies,))
        publisher = broker.publisher(queue)
        async with self.patch_broker(broker):
            await publisher.publish(None)

        mock.assert_called_once_with(())

    @pytest.mark.asyncio()
    async def test_none_batch_bodies_follow_publish_batch_entry_point(
        self, queue: str, mock: MagicMock
    ) -> None:
        class CaptureBodies(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                mock(cmd.batch_bodies)
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(CaptureBodies,))
        async with self.patch_broker(broker) as br:
            await br.publish_batch(None, topic=queue)

        mock.assert_called_once_with((None,))

    @pytest.mark.asyncio()
    async def test_none_batch_bodies_follow_publisher_batch_entry_point(
        self, queue: str, mock: MagicMock
    ) -> None:
        class CaptureBodies(BaseMiddleware):
            async def publish_scope(
                self, call_next: Callable[[Any], Awaitable[Any]], cmd: Any
            ) -> Any:
                mock(cmd.batch_bodies)
                return await call_next(cmd)

        broker = self.get_broker(middlewares=(CaptureBodies,))
        publisher = broker.publisher(queue, batch=True)
        async with self.patch_broker(broker):
            await publisher.publish(None)

        mock.assert_called_once_with((None,))

    @pytest.mark.asyncio()
    @pytest.mark.parametrize("default_key", (b"default", None))
    async def test_unkeyed_publish_message_wrapper_unwraps_body_in_batch(
        self,
        queue: str,
        mock: MagicMock,
        default_key: bytes | None,
    ) -> None:
        broker = self.get_broker()
        publisher = broker.publisher(queue, batch=True, key=default_key)

        @broker.subscriber(queue, batch=True)
        async def handle(msg: list[str]) -> None:
            mock(msg)

        async with self.patch_broker(broker):
            await publisher.publish(
                self.publish_message_cls("hello"),
                self.publish_message_cls("world"),
            )

        mock.assert_called_once_with(["hello", "world"])
