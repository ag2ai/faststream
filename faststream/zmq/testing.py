import asyncio
import logging
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast, overload

from typing_extensions import override

from faststream._internal.testing.broker import EnterType, TestBroker, change_producer
from faststream.exceptions import FeatureNotSupportedException, SubscriberNotFound
from faststream.response.publish_type import PublishType
from faststream.zmq.broker.broker import ZMQBroker
from faststream.zmq.config import (
    Destination,
    EndpointOptions,
    RouteKey,
    ZMQPattern,
    address_of,
    message_topic,
)
from faststream.zmq.message import ZMQRawMessage
from faststream.zmq.publisher.producer import ZMQProducer
from faststream.zmq.response import ZMQPublishCommand

if TYPE_CHECKING:
    from faststream.zmq.publisher.usecase import ZMQPublisher
    from faststream.zmq.subscriber.usecase import ZMQSubscriber

__all__ = ("TestZMQBroker",)


class TestZMQBroker(TestBroker[ZMQBroker, EnterType], broker=ZMQBroker):
    @overload
    def __init__(
        self: "TestZMQBroker[ZMQBroker]",
        broker: ZMQBroker,
        /,
        *,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestZMQBroker[tuple[ZMQBroker, ...]]",
        *brokers: ZMQBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: ZMQBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        super().__init__(
            *brokers,
            with_real=with_real,
            connect_only=connect_only,
        )

    def create_publisher_fake_subscriber(
        self, broker: ZMQBroker, publisher: "ZMQPublisher"
    ) -> tuple["ZMQSubscriber", bool]:
        broker._prepare_routes()
        publisher.prepare()
        route = broker.config.route(publisher.destination)
        for candidate in (s for b in self.brokers for s in b.subscribers):
            sub = cast("ZMQSubscriber", candidate)
            target = sub._outer_config.route(sub.destination)
            if (sub.topic == publisher.topic or route.pattern != ZMQPattern.PUB_SUB) and (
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
            ),
            persistent=False,
        ), False

    @contextmanager
    def _patch_producer(self, broker: ZMQBroker) -> Generator[None, None, None]:
        with change_producer(
            broker.config.broker_config, FakeProducer(broker, self.brokers)
        ):
            yield

    @override
    async def _fake_connect(self, broker: ZMQBroker, *args: Any, **kwargs: Any) -> None:
        broker._prepare_routes()


class FakeProducer(ZMQProducer):
    __slots__ = ("_offsets", "broker", "brokers")

    def __init__(self, broker: ZMQBroker, brokers: Sequence[ZMQBroker]) -> None:
        super().__init__(broker.config.broker_config)
        self.broker = broker
        self.brokers = brokers
        self._offsets: dict[str, int] = {}

    def _subscribers(self, topic: Destination) -> list["ZMQSubscriber"]:
        route = self.config.route(topic)
        result = []
        for broker in self.brokers:
            for sub in cast("list[ZMQSubscriber]", broker.subscribers):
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
        return result

    async def publish(self, cmd: ZMQPublishCommand) -> None:
        route = self.config.route(cmd.route)
        if route.pattern == ZMQPattern.REQ_REP:
            msg = "Use request() for a req_rep route"
            raise FeatureNotSupportedException(msg)
        raw = await self.build_message(cmd)
        handlers = self._subscribers(cmd.route)
        if route.pattern == ZMQPattern.PUB_SUB:
            for handler in handlers:
                await handler.process_message(replace(raw, topic=handler.topic))
        elif handlers:
            offset = self._offsets.get(route.endpoint, 0)
            self._offsets[route.endpoint] = offset + 1
            handler = handlers[offset % len(handlers)]
            await handler.process_message(replace(raw, topic=handler.topic))

    @override
    async def request(self, cmd: ZMQPublishCommand) -> ZMQRawMessage:
        route = self.config.route(cmd.route)
        if route.pattern != ZMQPattern.REQ_REP or route.publisher_bind:
            msg = "request() requires req_rep with publisher_bind=False"
            raise FeatureNotSupportedException(msg)
        handlers = self._subscribers(cmd.route)
        if not handlers:
            raise SubscriberNotFound
        handler = handlers[0]

        async def exchange() -> ZMQRawMessage:
            raw = await self.build_message(cmd)
            try:
                result = await handler.process_message(replace(raw, topic=handler.topic))
                if not handler._no_reply:
                    producer = cast("ZMQProducer", handler._outer_config.producer)
                    response = await producer.build_message(
                        ZMQPublishCommand(
                            result.body,
                            destination=handler.destination,
                            headers=result.headers,
                            correlation_id=result.correlation_id,
                            _publish_type=PublishType.REQUEST,
                        )
                    )
                    return replace(response, topic=message_topic(cmd.route))
            except Exception as exc:
                handler._outer_config.logger.log(
                    "ZeroMQ request handler failed", log_level=logging.ERROR, exc_info=exc
                )
            pending: asyncio.Future[ZMQRawMessage] = (
                asyncio.get_running_loop().create_future()
            )
            return await pending

        return await asyncio.wait_for(exchange(), cmd.timeout)
