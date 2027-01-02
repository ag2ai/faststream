import asyncio
from collections.abc import Callable
from uuid import uuid4

import pytest
import zmq

from faststream import FastStream
from faststream.specification import AsyncAPI
from faststream.zmq import (
    PushPullRouter,
    ReqRepRouter,
    ZMQPattern,
)
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestPatternRouters(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "mode",
        (
            pytest.param("fake", id="fake"),
            pytest.param("tcp", marks=pytest.mark.connected, id="tcp"),
            pytest.param("inproc", marks=pytest.mark.connected, id="inproc"),
        ),
    )
    async def test_standalone_pattern_routers_pipeline(
        self, mode: str, endpoint_for: Callable[[str], str]
    ) -> None:
        incoming, events, rpc = (endpoint_for(mode) for _ in range(3))
        broker = self.get_broker()
        jobs = self.get_router(PushPullRouter, incoming)
        notifications = self.get_router(events)
        requests = self.get_router(ReqRepRouter, rpc)
        seen: set[str] = set()
        done = asyncio.Event()

        @jobs.subscriber()
        @notifications.publisher("orders.created")
        async def handle(name: str, user_id: int) -> str:
            assert (name, user_id) == ("John", 1)
            return "Hi!"

        @notifications.subscriber("orders.")
        async def broad(message: str) -> None:
            assert message == "Hi!"
            seen.add("broad")
            if seen == {"broad", "created"}:
                done.set()

        @notifications.subscriber("orders.created")
        async def created(message: str) -> None:
            assert message == "Hi!"
            seen.add("created")
            if seen == {"broad", "created"}:
                done.set()

        @notifications.subscriber("payments.")
        async def payments(message: str) -> None:
            pytest.fail(message)

        @requests.subscriber()
        async def echo(message: str) -> str:
            return message + "!"

        requester = requests.publisher()
        broker.include_routers(jobs, notifications, requests)
        async with self.patch_broker(broker, with_real=mode != "fake") as client:
            await publish_until(
                lambda: client.publish({"name": "John", "user_id": 1}, incoming), done
            )
            response = await requester.request("hello")
            assert await response.decode() == "hello!"

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub-sub"),
            pytest.param(ZMQPattern.REQ_REP, id="req-rep"),
        ),
    )
    @pytest.mark.parametrize(
        "explicit",
        (pytest.param(False, id="implicit"), pytest.param(True, id="explicit")),
    )
    async def test_broker_router_factory(
        self, pattern: ZMQPattern, explicit: bool, with_real: bool
    ) -> None:
        endpoint = f"inproc://{uuid4()}"
        broker = self.get_broker(
            endpoint_aliases={"bus": endpoint},
        )
        if explicit:
            router = broker.router("bus", pattern=pattern)
        else:
            if pattern == ZMQPattern.PUSH_PULL:
                router = self.get_router(PushPullRouter, "bus")
            elif pattern == ZMQPattern.PUB_SUB:
                router = self.get_router("bus")
            else:
                router = self.get_router(ReqRepRouter, "bus")
            broker.include_router(router)
        done = asyncio.Event()

        @router.subscriber()
        async def handle(message: str) -> str:
            assert message == "hello"
            done.set()
            return "world"

        publisher = router.publisher()
        async with self.patch_broker(broker, with_real=with_real):
            if pattern is ZMQPattern.REQ_REP:
                assert await (await publisher.request("hello")).decode() == "world"
            else:
                await publish_until(lambda: publisher.publish("hello"), done)
        assert router.parent is broker

    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    async def test_pattern_router_schema_before_connect(self, version: str) -> None:
        broker = self.get_broker(endpoint_aliases={"bus": "inproc://events"})
        router = broker.router("bus", pattern=ZMQPattern.PUB_SUB, prefix="orders.")

        @router.subscriber("created")
        @router.publisher("processed")
        async def handle(message: str) -> str:
            return message

        schema = (
            FastStream(broker, specification=AsyncAPI(schema_version=version))
            .schema.to_specification()
            .to_jsonable()
        )
        assert len(schema["channels"]) == 2
        assert {route.endpoint for route in broker.config.routes.values()} == {
            "inproc://events"
        }
        assert {route.pattern for route in broker.config.routes.values()} == {
            ZMQPattern.PUB_SUB
        }

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_pubsub_topic_override_does_not_resolve_an_alias(
        self, with_real: bool
    ) -> None:
        broker = self.get_broker(
            endpoint_aliases={
                "bus": f"inproc://{uuid4()}",
                "created": f"inproc://{uuid4()}",
            }
        )
        router = self.get_router(
            "bus", prefix="orders.", subscriber_bind=False, publisher_bind=True
        )
        done = asyncio.Event()

        @router.subscriber("created")
        async def handle(message: str) -> None:
            assert message == "hello"
            done.set()

        @broker.subscriber("created")
        async def unrelated(message: str) -> None:
            pytest.fail(message)

        publisher = router.publisher("initial")
        broker.include_router(router)
        async with self.patch_broker(broker, with_real=with_real):
            await publish_until(lambda: publisher.publish("hello", topic="created"), done)


class TestConnectedPatternRouters(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_pubsub_alias_prefix_and_native_peer(self, endpoint: str) -> None:
        context = self.context
        broker = self.get_broker(endpoint_aliases={"bus": endpoint})
        router = self.get_router("bus", prefix="orders.", subscriber_bind=False)
        done = asyncio.Event()

        @router.subscriber()
        async def handle(message: str) -> None:
            assert message == "hello"
            done.set()

        broker.include_router(router)
        peer = context.socket(zmq.PUB)
        peer.bind(endpoint)
        try:
            await broker.start()

            async def send() -> None:
                await peer.send_multipart([b"orders.created", b"hello"])

            await publish_until(send, done)
        finally:
            await broker.stop()
            peer.close(linger=0)

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        ("pattern", "kind"),
        (
            pytest.param(ZMQPattern.PUB_SUB, zmq.SUB, id="pub-sub"),
            pytest.param(ZMQPattern.REQ_REP, zmq.REP, id="req-rep"),
        ),
    )
    async def test_native_pattern_without_handlers(
        self, pattern: ZMQPattern, kind: int
    ) -> None:
        broker = self.get_broker(endpoint_aliases={"a": "inproc://native"})
        broker.router("a", pattern=pattern)
        async with broker:
            connection = await broker.connect()
            socket = connection.socket("a", "subscriber")
            assert socket.getsockopt(zmq.TYPE) == kind
            assert connection.socket("inproc://native", "subscriber") is socket
