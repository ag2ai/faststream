from collections import defaultdict
from collections.abc import Generator, Iterable, Sequence
from contextlib import ExitStack, contextmanager
from typing import TYPE_CHECKING, Any, Optional, cast, overload
from unittest.mock import AsyncMock, MagicMock

import anyio
from nats.aio.msg import Msg
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream._internal.testing.broker import EnterType, TestBroker
from faststream._internal.types import IdGenerator
from faststream.exceptions import SubscriberNotFound
from faststream.message import gen_cor_id
from faststream.nats.broker import NatsBroker
from faststream.nats.parser import NatsParser
from faststream.nats.publisher.producer import NatsFastProducer
from faststream.nats.response import NatsPublishIncrementCommand
from faststream.nats.schemas import PubAck
from faststream.nats.schemas.js_stream import is_subject_match_wildcard

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.configs.broker import ConfigComposition
    from faststream._internal.parser import CodecProto
    from faststream.nats.configs import NatsBrokerConfig
    from faststream.nats.publisher.usecase import LogicPublisher
    from faststream.nats.response import NatsPublishCommand
    from faststream.nats.subscriber.usecases.basic import LogicSubscriber

__all__ = ("TestNatsBroker",)


@contextmanager
def change_producer(
    config: "ConfigComposition[NatsBrokerConfig]",
    producer: "NatsFastProducer",
) -> Generator[None, None, None]:
    old_producer, config.broker_config.producer = (
        config.broker_config.producer,
        producer,
    )
    old_js_producer, config.broker_config.js_producer = (
        config.broker_config.js_producer,
        producer,
    )
    try:
        yield
    finally:
        config.broker_config.producer = old_producer
        config.broker_config.js_producer = old_js_producer


class TestNatsBroker(
    TestBroker[NatsBroker, EnterType],
    broker=NatsBroker,
):
    """A class to test NATS brokers."""

    @overload
    def __init__(
        self: "TestNatsBroker[NatsBroker]",
        broker: NatsBroker,
        /,
        *,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestNatsBroker[tuple[NatsBroker, ...]]",
        *brokers: NatsBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: NatsBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        super().__init__(
            *brokers,
            with_real=with_real,
            connect_only=connect_only,
        )
        # The values of the distributed counters, by subject.
        # All the brokers of this client share them, as on a real server.
        self.counters: defaultdict[str, int] = defaultdict(int)

    def create_publisher_fake_subscriber(
        self,
        broker: NatsBroker,
        publisher: "LogicPublisher",
    ) -> tuple["LogicSubscriber[Any]", bool]:
        publisher_stream = publisher.stream.name if publisher.stream else None

        sub: LogicSubscriber[Any] | None = None
        for handler in (s for b in self.brokers for s in b.subscribers):
            handler = cast("LogicSubscriber[Any]", handler)
            if _is_handler_matches(handler, publisher.subject.template, publisher_stream):
                sub = handler
                break

        if sub is None:
            is_real = False
            sub = broker.subscriber(
                publisher.subject.template,
                persistent=False,
                stream=publisher_stream,
            )
        else:
            is_real = True

        return sub, is_real

    @contextmanager
    def _patch_producer(self, broker: NatsBroker) -> Generator[None, None, None]:
        fake_producer = FakeProducer(broker, self.brokers, self.counters)

        with ExitStack() as es:
            es.enter_context(change_producer(broker.config, fake_producer))
            yield

    @override
    async def _fake_connect(
        self,
        broker: NatsBroker,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        if not broker.config.connection_state:
            broker.config.connection_state.connect(*_make_fake_connection())

    def _fake_start(self, broker: NatsBroker, *args: Any, **kwargs: Any) -> None:
        if not broker.config.connection_state:
            broker.config.connection_state.connect(*_make_fake_connection())
        return super()._fake_start(broker, *args, **kwargs)


def _make_fake_connection() -> tuple[AsyncMock, AsyncMock]:
    connection = AsyncMock()
    connection._remove_sub = MagicMock()

    sub = AsyncMock()
    sub._stop_processing = MagicMock()
    sub._conn = connection
    sub._sub = None

    connection.subscribe.return_value = sub

    jetstream = AsyncMock()
    jetstream.subscribe.return_value = sub

    return connection, jetstream


class FakeProducer(NatsFastProducer):
    def __init__(
        self,
        broker: NatsBroker,
        brokers: Sequence[NatsBroker],
        counters: defaultdict[str, int] | None = None,
    ) -> None:
        self.broker = broker
        self.brokers = brokers
        # The values of the distributed counters, by subject
        self.counters = defaultdict(int) if counters is None else counters

        default = NatsParser(pattern="", is_ack_disabled=True)
        self._parser = ParserComposition(broker._parser, default.parse_message)
        self._decoder = ParserComposition(broker._decoder, default.decode_message)
        self.codec = broker.config.broker_codec or DefaultCodec()

    @property
    def subscribers(self) -> Iterable["LogicSubscriber[Any]"]:
        return (
            cast("LogicSubscriber[Any]", s) for b in self.brokers for s in b.subscribers
        )

    @override
    async def publish(self, cmd: "NatsPublishCommand") -> PubAck | None:
        if not isinstance(cmd, NatsPublishIncrementCommand):
            await self._publish_body(cmd.body, cmd)
            return None

        # A counter stream stores the new value of the counter in the message body
        self.counters[cmd.destination] += cmd.value
        value = self.counters[cmd.destination]
        await self._publish_body({"val": str(value)}, cmd)
        return PubAck(stream=cmd.stream or "", seq=0, val=str(value))

    @override
    async def publish_batch(self, cmd: "NatsPublishCommand") -> PubAck:
        for body in cmd.batch_bodies:
            await self._publish_body(body, cmd)

        # The acknowledgement that a new stream sends for this batch
        return PubAck(stream=cmd.stream or "", seq=len(cmd.batch_bodies))

    async def _publish_body(self, body: Any, cmd: "NatsPublishCommand") -> None:
        incoming = await build_message(
            message=body,
            subject=cmd.destination,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            reply_to=cmd.reply_to,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )

        for handler in _find_handler(
            self.subscribers,
            cmd.destination,
            cmd.stream,
        ):
            msg: list[PatchedMessage] | PatchedMessage

            if (pull := getattr(handler, "pull_sub", None)) and pull.batch:
                msg = [incoming]
            else:
                msg = incoming

            await self._execute_handler(msg, cmd.destination, handler)

    @override
    async def request(self, cmd: "NatsPublishCommand") -> "PatchedMessage":
        incoming = await build_message(
            message=cmd.body,
            subject=cmd.destination,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )

        for handler in _find_handler(
            self.subscribers,
            cmd.destination,
            cmd.stream,
        ):
            msg: list[PatchedMessage] | PatchedMessage

            if (pull := getattr(handler, "pull_sub", None)) and pull.batch:
                msg = [incoming]
            else:
                msg = incoming

            with anyio.fail_after(cmd.timeout):
                return await self._execute_handler(msg, cmd.destination, handler)

        raise SubscriberNotFound

    async def _execute_handler(
        self,
        msg: Any,
        subject: str,
        handler: "LogicSubscriber[Any]",
    ) -> "PatchedMessage":
        result = await handler.process_message(msg)

        return await build_message(
            subject=subject,
            message=result.body,
            headers=result.headers,
            correlation_id=result.correlation_id,
            serializer=self.broker.config.fd_config._serializer,
            codec=self.codec,
            id_generator=self.broker.config.id_generator,
        )


def _find_handler(
    subscribers: Iterable["LogicSubscriber[Any]"],
    subject: str,
    stream: str | None = None,
) -> Generator["LogicSubscriber[Any]", None, None]:
    published_queues = set()
    for handler in subscribers:
        if _is_handler_matches(handler, subject, stream):
            if queue := getattr(handler, "queue", None):
                if queue in published_queues:
                    continue
                else:
                    published_queues.add(queue)
            yield handler


def _is_handler_matches(
    handler: "LogicSubscriber[Any]",
    subject: str,
    stream: str | None = None,
) -> bool:
    if stream:
        if not (handler_stream := getattr(handler, "stream", None)):
            return False

        if stream != handler_stream.name:
            return False

    if is_subject_match_wildcard(subject, handler.subject.broker_address):
        return True

    for filter_subject in handler.filter_subjects or ():
        if is_subject_match_wildcard(subject, filter_subject):
            return True

    return False


async def build_message(
    message: "SendableMessage",
    subject: str,
    *,
    reply_to: str = "",
    correlation_id: str | None = None,
    headers: dict[str, str] | None = None,
    serializer: Optional["SerializerProto"] = None,
    codec: Optional["CodecProto"] = None,
    id_generator: IdGenerator = gen_cor_id,
) -> "PatchedMessage":
    if codec is None:
        codec = DefaultCodec()
    msg, content_type = await codec.encode(message, serializer=serializer)
    return PatchedMessage(
        _client=None,  # type: ignore[arg-type]
        subject=subject,
        reply=reply_to,
        data=msg,
        headers={
            "content-type": content_type or "",
            "correlation_id": correlation_id or id_generator(),
            **(headers or {}),
        },
    )


class PatchedMessage(Msg):
    async def ack(self) -> None:
        pass

    async def ack_sync(
        self,
        timeout: float = 1,
    ) -> "PatchedMessage":  # pragma: no cover
        return self

    async def nak(self, delay: float | None = None) -> None:
        pass

    async def term(self) -> None:
        pass

    async def in_progress(self) -> None:
        pass
