import asyncio
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import ExitStack, asynccontextmanager, contextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast, overload
from weakref import WeakValueDictionary

import zmq
from typing_extensions import override

from faststream._internal.testing.broker import (
    EnterType,
    TestBroker,
    change_producer,
    patch_broker_calls,
)
from faststream.exceptions import (
    FeatureNotSupportedException,
    SetupError,
    SubscriberNotFound,
)
from faststream.zmq.broker.broker import ZMQBroker
from faststream.zmq.config import (
    EndpointOptions,
    RouteKey,
    ZMQPattern,
    address_of,
    message_topic,
)
from faststream.zmq.message import ZMQRawMessage, ZMQReply
from faststream.zmq.parser import ZMQParser
from faststream.zmq.publisher.producer import ZMQProducer
from faststream.zmq.response import ZMQPublishCommand
from faststream.zmq.subscriber.queue import ManualQueue

if TYPE_CHECKING:
    from faststream.zmq.publisher.usecase import ZMQPublisher
    from faststream.zmq.subscriber.usecases import ReqRepSubscriber, ZMQSubscriber

__all__ = ("TestZMQBroker",)

_PeerKey = tuple[str, int | None]


class ManualReceiver(ManualQueue):
    __slots__ = ("broker", "reading", "route")

    def __init__(self, broker: ZMQBroker, sub: "ZMQSubscriber") -> None:
        self.broker = broker
        self.route = broker.config.route(sub.destination)
        self.reading = False
        limit = broker.config.socket_options.get(zmq.RCVHWM, 1000)
        super().__init__(int(limit) if self.route.pattern == ZMQPattern.PUB_SUB else 0)

    @contextmanager
    def manual_read(self) -> Generator[None, None, None]:
        if self.route.pattern != ZMQPattern.PUB_SUB:
            active = sum(
                sub.running
                and self.broker.config.route(sub.destination).endpoint
                == self.route.endpoint
                for sub in cast("list[ZMQSubscriber]", self.broker.subscribers)
            )
            if self.reading or active > 1:
                msg = "Manual PULL and REP reads require an exclusive receiver"
                raise SetupError(msg)
        self.reading = True
        try:
            yield
        finally:
            self.reading = False


class TestZMQBroker(TestBroker[ZMQBroker, EnterType], broker=ZMQBroker):
    @overload
    def __init__(
        self: "TestZMQBroker[ZMQBroker]",
        broker: ZMQBroker,
        /,
        *,
        with_real: bool = False,
        with_fake_subscribers: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestZMQBroker[tuple[ZMQBroker, ...]]",
        *brokers: ZMQBroker,
        with_real: bool = False,
        with_fake_subscribers: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: ZMQBroker,
        with_real: bool = False,
        with_fake_subscribers: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        self._with_fake_subscribers = with_fake_subscribers
        self._offsets: dict[_PeerKey, int] = {}
        self._locks: WeakValueDictionary[_PeerKey, asyncio.Lock] = WeakValueDictionary()
        self._requests: set[asyncio.Task[None]] = set()
        super().__init__(
            *brokers,
            with_real=with_real,
            connect_only=connect_only,
        )

    @asynccontextmanager
    async def _create_ctx(self) -> AsyncGenerator[list[ZMQBroker], None]:
        self._locks.clear()
        self._offsets.clear()
        with ExitStack() as stack:
            for broker in self.brokers:
                if broker._connection is None:
                    stack.callback(broker.config.broker_config.reset_routes)
                elif not self.with_real:
                    stack.enter_context(
                        broker.config.broker_config.registering_routes(temporary=True)
                    )
                broker._prepare_routes()
                if not self.with_real:
                    config = broker.config.broker_config
                    stack.callback(setattr, config, "in_memory", config.in_memory)
                    config.in_memory = True
                    for sub in cast("list[ZMQSubscriber]", broker.subscribers):
                        stack.callback(setattr, sub, "running", sub.running)
                        if not sub.calls:
                            receiver = ManualReceiver(broker, sub)
                            stack.callback(
                                setattr, sub, "_test_receiver", sub._test_receiver
                            )
                            stack.callback(receiver.close)
                            sub._test_receiver = receiver
                if self.with_real:
                    stack.enter_context(
                        change_producer(
                            broker.config.broker_config, RecordingProducer(broker)
                        )
                    )
            if self.with_real and self._with_fake_subscribers:
                for broker in self.brokers:
                    for publisher in cast("list[ZMQPublisher]", broker.publishers):
                        stack.enter_context(self._temporary_pull(broker, publisher))
            async with super()._create_ctx() as brokers:
                try:
                    yield brokers
                finally:
                    for task in self._requests:
                        task.cancel()
                    if self._requests:
                        await asyncio.gather(*self._requests, return_exceptions=True)

    @override
    def _fake_start(self, broker: ZMQBroker, *args: Any, **kwargs: Any) -> None:
        for publisher in cast("list[ZMQPublisher]", broker.publishers):
            if publisher.is_test:
                continue
            publisher.set_test(with_fake=False)
        patch_broker_calls(broker)
        for subscriber in broker.subscribers:
            subscriber._post_start()

    @contextmanager
    def _temporary_pull(
        self, broker: ZMQBroker, publisher: "ZMQPublisher"
    ) -> Generator[None, None, None]:
        route = broker.config.route(publisher.destination)
        if route.pattern != ZMQPattern.PUSH_PULL:
            yield
            return
        sub, existing = self.create_publisher_fake_subscriber(broker, publisher)
        if existing:
            yield
            return
        try:

            @sub
            async def sink(body: Any) -> None:
                pass

            yield
        finally:
            broker._subscribers.discard(sub)

    def create_publisher_fake_subscriber(
        self, broker: ZMQBroker, publisher: "ZMQPublisher"
    ) -> tuple["ZMQSubscriber", bool]:
        publisher.prepare()
        route = broker.config.route(publisher.destination)
        brokers = self.brokers
        if self.with_real and route.endpoint.startswith("inproc://"):
            context_id = _context_id(broker)
            brokers = tuple(
                other
                for other in self.brokers
                if other is broker
                or (context_id is not None and _context_id(other) == context_id)
            )
        for candidate in (s for b in brokers for s in b.subscribers):
            sub = cast("ZMQSubscriber", candidate)
            target = sub._outer_config.route(sub.destination)
            if (
                publisher.topic.startswith(sub.topic)
                or route.pattern != ZMQPattern.PUB_SUB
            ) and (
                target.endpoint,
                target.pattern,
            ) == (route.endpoint, route.pattern):
                return sub, True
        destination = publisher.destination
        return broker._create_subscriber(
            EndpointOptions(
                address=address_of(destination),
                topic=destination.topic if isinstance(destination, RouteKey) else None,
                pattern=route.pattern,
                bind=not route.publisher_bind,
            ),
            persistent=False,
        ), False

    @contextmanager
    def _patch_producer(self, broker: ZMQBroker) -> Generator[None, None, None]:
        with change_producer(
            broker.config.broker_config,
            FakeProducer(
                broker, self.brokers, self._offsets, self._locks, self._requests
            ),
        ):
            yield

    @override
    async def _fake_connect(self, broker: ZMQBroker, *args: Any, **kwargs: Any) -> None:
        broker._prepare_routes()


def _context_id(broker: ZMQBroker) -> int | None:
    context = (
        broker._connection.context
        if broker._connection is not None
        else broker._zmq_context
    )
    return context.underlying if context is not None else None


class RecordingProducer(ZMQProducer):
    __slots__ = ("broker",)

    def __init__(self, broker: ZMQBroker) -> None:
        super().__init__(broker.config.broker_config)
        self.broker = broker

    @override
    async def _on_send(self, cmd: ZMQPublishCommand, raw: ZMQRawMessage) -> None:
        route = self._route(cmd)
        for publisher in cast("list[ZMQPublisher]", self.broker.publishers):
            if not publisher.is_test or self.config.route(publisher.destination) != route:
                continue
            if route.pattern == ZMQPattern.PUB_SUB and publisher.topic != raw.topic:
                continue
            message = await ZMQParser.parse_message(
                replace(raw, frames=raw.frames.copy())
            )
            message.set_decoder((cmd.codec or self.codec).decode)
            await publisher._recorder.record(message)


class FakeProducer(RecordingProducer):
    __slots__ = ("_limiter", "_locks", "_offsets", "_requests", "brokers")

    def __init__(
        self,
        broker: ZMQBroker,
        brokers: Sequence[ZMQBroker],
        offsets: dict[_PeerKey, int],
        locks: WeakValueDictionary[_PeerKey, asyncio.Lock],
        requests: set[asyncio.Task[None]],
    ) -> None:
        super().__init__(broker)
        self.brokers = brokers
        self._offsets = offsets
        self._locks = locks
        self._requests = requests
        self._limiter = asyncio.Semaphore(self.config.max_requests)

    def _peer_key(self, endpoint: str) -> _PeerKey:
        if endpoint.startswith("inproc://"):
            return endpoint, _context_id(self.broker)
        return endpoint, None

    def _subscribers(self, cmd: ZMQPublishCommand) -> list["ZMQSubscriber"]:
        route = self._route(cmd)
        topic = cmd.route
        groups: list[list[ZMQSubscriber]] = []
        inproc = route.endpoint.startswith("inproc://")
        context_id = _context_id(self.broker)
        for broker in self.brokers:
            if inproc and _context_id(broker) != context_id:
                continue
            result = []
            for sub in cast("list[ZMQSubscriber]", broker.subscribers):
                if not sub.running or (not sub.calls and sub._test_receiver is None):
                    continue
                target = broker.config.route(sub.destination)
                matches = (
                    message_topic(topic).startswith(sub.topic)
                    if route.pattern == ZMQPattern.PUB_SUB
                    else True
                )
                if matches and (target.endpoint, target.pattern) == (
                    route.endpoint,
                    route.pattern,
                ):
                    result.append(sub)
            if result:
                groups.append(result)
        if not groups or route.pattern == ZMQPattern.PUB_SUB:
            return [sub for group in groups for sub in group]
        key = self._peer_key(route.endpoint)
        offset = self._offsets.get(key, 0)
        self._offsets[key] = offset + 1
        turn, index = divmod(offset, len(groups))
        handlers = [sub for sub in groups[index] if sub.calls] or groups[index]
        return [handlers[turn % len(handlers)]]

    async def publish(self, cmd: ZMQPublishCommand) -> None:
        if cmd.reply is not None:
            await super().publish(cmd)
            return
        route = self._route(cmd)
        if route.pattern == ZMQPattern.REQ_REP:
            msg = "Use request() for a req_rep route"
            raise FeatureNotSupportedException(msg)
        raw = await self.build_message(cmd)
        await self._on_send(cmd, raw)
        handlers = self._subscribers(cmd)
        pub_sub = route.pattern == ZMQPattern.PUB_SUB
        failure: Exception | None = None
        for handler in handlers:
            delivery = (
                replace(raw, subscription=handler.topic, frames=raw.frames.copy())
                if pub_sub
                else replace(raw, topic=handler.topic)
            )
            if handler._test_receiver:
                handler._test_receiver.deliver(delivery)
            else:
                try:
                    await handler.process_message(delivery)
                except Exception as exc:
                    if failure is None:
                        failure = exc
        if failure is not None:
            raise failure

    @override
    async def request(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        route = self._route(cmd)
        route.validate_request()

        async def serve(
            raw: ZMQRawMessage, pending: asyncio.Future[ZMQRawMessage]
        ) -> None:
            try:
                async with self._locks.setdefault(
                    self._peer_key(route.endpoint), asyncio.Lock()
                ):
                    handlers = self._subscribers(cmd)
                    if not handlers:
                        raise SubscriberNotFound
                    handler = cast("ReqRepSubscriber", handlers[0])
                    if handler._test_receiver:
                        handler._test_receiver.deliver(replace(raw, topic=handler.topic))
                        return
                    await handler.process_request(
                        replace(
                            raw,
                            topic=handler.topic,
                            reply=ZMQReply(socket=None, pending=pending),
                        )
                    )
            except asyncio.CancelledError:
                pending.cancel()
                raise
            except Exception as exc:
                if not pending.done():
                    pending.set_exception(exc)

        async def exchange() -> ZMQRawMessage:
            async with self._limiter:
                raw = await self.build_message(cmd)
                await self._on_send(cmd, raw)
                pending: asyncio.Future[ZMQRawMessage] = (
                    asyncio.get_running_loop().create_future()
                )
                task = asyncio.create_task(serve(raw, pending))
                self._requests.add(task)
                task.add_done_callback(self._requests.discard)
                response = await pending
                return replace(response, topic=message_topic(cmd.route))

        return await asyncio.wait_for(exchange(), cmd.timeout)
