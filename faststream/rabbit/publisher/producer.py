from abc import abstractmethod
from contextlib import nullcontext
from typing import (
    TYPE_CHECKING,
    Optional,
    cast,
)
from weakref import WeakKeyDictionary

import anyio
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream._internal.producer import ProducerProto
from faststream._internal.types import IdGenerator
from faststream.exceptions import FeatureNotSupportedException
from faststream.message import gen_cor_id
from faststream.rabbit.connection import ConnectionPool
from faststream.rabbit.helpers.operation_tracker import OperationTracker
from faststream.rabbit.parser import AioPikaParser
from faststream.rabbit.response import RabbitPublishCommand
from faststream.rabbit.schemas import RABBIT_REPLY

if TYPE_CHECKING:
    from types import TracebackType

    import aiormq
    from aio_pika import IncomingMessage, Message, RobustChannel, RobustQueue
    from aio_pika.abc import AbstractIncomingMessage
    from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        AsyncCallable,
        CustomCallable,
    )
    from faststream.rabbit.helpers import RabbitDeclarer


class AioPikaFastProducer(ProducerProto[RabbitPublishCommand]):
    __slots__ = ()

    def connect(
        self,
        serializer: Optional["SerializerProto"] = None,
        codec: Optional["CodecProto"] = None,
    ) -> None: ...

    def disconnect(self) -> None: ...

    @abstractmethod
    async def publish(
        self,
        cmd: "RabbitPublishCommand",
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]: ...

    @abstractmethod
    async def request(self, cmd: "RabbitPublishCommand") -> "IncomingMessage": ...

    @override
    async def publish_batch(self, cmd: "RabbitPublishCommand") -> None:
        msg = "RabbitMQ doesn't support publishing in batches."
        raise FeatureNotSupportedException(msg)


class FakeAioPikaFastProducer(AioPikaFastProducer):
    __slots__ = ()

    def __bool__(self) -> bool:
        return False

    def connect(
        self,
        serializer: Optional["SerializerProto"] = None,
        codec: Optional["CodecProto"] = None,
    ) -> None:
        raise NotImplementedError

    def disconnect(self) -> None:
        raise NotImplementedError

    @override
    async def publish(
        self,
        cmd: "RabbitPublishCommand",
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]:
        raise NotImplementedError

    @override
    async def request(self, cmd: "RabbitPublishCommand") -> "IncomingMessage":
        raise NotImplementedError


class AioPikaFastProducerImpl(AioPikaFastProducer):
    """A class for fast producing messages using aio-pika."""

    __slots__ = (
        "__default_pool",
        "__locks",
        "_decoder",
        "_operations",
        "_parser",
        "codec",
        "declarer",
        "id_generator",
        "serializer",
    )

    _decoder: "AsyncCallable"
    _parser: "AsyncCallable"

    def __init__(
        self,
        *,
        declarer: "RabbitDeclarer",
        parser: Optional["CustomCallable"],
        decoder: Optional["CustomCallable"],
        id_generator: IdGenerator = gen_cor_id,
        default_pool: ConnectionPool | None = None,
        operations: OperationTracker | None = None,
    ) -> None:
        self.__default_pool = default_pool
        self._operations = operations or OperationTracker()
        self.declarer = declarer
        self.id_generator = id_generator

        self.__locks: WeakKeyDictionary[RobustChannel, anyio.Lock] = WeakKeyDictionary()
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()

        default_parser = AioPikaParser()
        self._parser = ParserComposition(parser, default_parser.parse_message)
        self._decoder = ParserComposition(decoder, default_parser.decode_message)

    def connect(
        self,
        serializer: Optional["SerializerProto"] = None,
        codec: Optional["CodecProto"] = None,
    ) -> None:
        self.serializer = serializer
        self.codec = codec or DefaultCodec()

    def disconnect(self) -> None:
        self.__locks.clear()

    @override
    async def publish(
        self,
        cmd: "RabbitPublishCommand",
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]:
        with self._operations:
            message = await self._encode(cmd, reply_to=cmd.reply_to)
            if cmd.reply_channel is not None:
                return await self._publish(cmd, message, cmd.reply_channel)
            if self.__default_pool is not None and cmd.connection is None:
                cmd.connection = self.__default_pool
            with (
                anyio.fail_after(cmd.timeout)
                if cmd.timeout is not None
                else nullcontext()
            ):
                if cmd.connection is None and cmd.channel is None:
                    return await self._publish(cmd, message)
                async with self.declarer.acquire(
                    connection=cmd.connection,
                    channel=cmd.channel,
                ) as physical:
                    return await self._publish(cmd, message, physical)

    @override
    async def request(self, cmd: "RabbitPublishCommand") -> "IncomingMessage":
        with self._operations:
            if self.__default_pool is not None and cmd.connection is None:
                cmd.connection = self.__default_pool
            # A failed Direct Reply-To cancellation must never close a subscriber channel.
            with (
                nullcontext()
                if cmd.connection is None and cmd.channel is None
                else anyio.fail_after(cmd.timeout)
            ):
                async with self.declarer.acquire(
                    connection=cmd.connection,
                    channel=cmd.channel,
                    rpc=True,
                ) as physical:
                    queue = await self.declarer.declare_queue(
                        RABBIT_REPLY, physical=physical
                    )
                    return await self._request(cmd, queue)

    async def _request(
        self,
        cmd: "RabbitPublishCommand",
        queue: "RobustQueue",
    ) -> "IncomingMessage":
        physical = cast("RobustChannel", queue.channel)
        # Only the broker's own pool guarantees an exclusive connection until
        # Basic.CancelOk. External factories can return the same object twice.
        lock = None
        if (
            not isinstance(cmd.connection, ConnectionPool)
            and (lock := self.__locks.get(physical)) is None
        ):
            self.__locks[physical] = lock = anyio.Lock()
        async with _RPCCallback(lock, queue, physical, self.declarer) as response_queue:
            with (
                anyio.fail_after(cmd.timeout)
                if cmd.connection is None and cmd.channel is None
                else nullcontext()
            ):
                message = await self._encode(cmd, reply_to=RABBIT_REPLY.name)
                await self._publish(cmd, message, physical)
                return await response_queue.receive()

    async def _encode(self, cmd: "RabbitPublishCommand", *, reply_to: str) -> "Message":
        return await AioPikaParser.encode_message(
            message=cmd.body,
            reply_to=reply_to,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            serializer=self.serializer,
            codec=self.codec,
            id_generator=self.id_generator,
            **cmd.message_options,
        )

    async def _publish(
        self,
        cmd: "RabbitPublishCommand",
        message: "Message",
        physical: Optional["RobustChannel"] = None,
    ) -> Optional["aiormq.abc.ConfirmationFrameType"]:
        exchange = await self.declarer.declare_exchange(
            exchange=cmd.exchange, declare=False, physical=physical
        )
        return await exchange.publish(
            message=message,
            routing_key=cmd.destination,
            **cmd.publish_options,
        )


class _RPCCallback:
    """Keep one Direct Reply-To consumer on a channel until cancellation completes."""

    __slots__ = (
        "consumer_tag",
        "declarer",
        "lock",
        "physical",
        "queue",
        "receive_response_stream",
        "send_response_stream",
    )

    _cleanup_timeout = 1.0

    def __init__(
        self,
        lock: "anyio.Lock | None",
        callback_queue: "RobustQueue",
        physical: "RobustChannel",
        declarer: "RabbitDeclarer",
    ) -> None:
        self.declarer = declarer
        self.physical = physical
        self.lock = lock
        self.queue = callback_queue

    async def __aenter__(self) -> "MemoryObjectReceiveStream[IncomingMessage]":
        self.send_response_stream: MemoryObjectSendStream[AbstractIncomingMessage]
        self.receive_response_stream: MemoryObjectReceiveStream[AbstractIncomingMessage]

        if self.lock is not None:
            await self.lock.acquire()

        (
            self.send_response_stream,
            self.receive_response_stream,
        ) = anyio.create_memory_object_stream(max_buffer_size=1)

        subscribed = False
        try:
            self.consumer_tag = await self.queue.consume(
                callback=self.send_response_stream.send,
                no_ack=True,
            )
            subscribed = True
        finally:
            if not subscribed:
                await self._finish(invalidate=True)

        return cast(
            "MemoryObjectReceiveStream[IncomingMessage]",
            self.receive_response_stream,
        )

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Optional["TracebackType"] = None,
    ) -> None:
        cancelled = False
        try:
            with anyio.move_on_after(self._cleanup_timeout, shield=True):
                await self.queue.cancel(self.consumer_tag)
                cancelled = True
            if not cancelled and exc_type is None:
                msg = "Timed out cancelling RabbitMQ Direct Reply-To consumer."
                raise TimeoutError(msg)
        except Exception as cleanup_error:
            if exc_val is not None:
                raise exc_val from cleanup_error
            raise
        finally:
            await self._finish(invalidate=not cancelled)

    async def _finish(self, *, invalidate: bool) -> None:
        try:
            # A failed subscribe or cancel leaves the consumer's state uncertain.
            if invalidate:
                self.declarer.invalidate(self.physical)
                with anyio.move_on_after(self._cleanup_timeout, shield=True):
                    await self.physical.close()
        finally:
            if self.lock is not None:
                self.lock.release()
            self.send_response_stream.close()
            self.receive_response_stream.close()
