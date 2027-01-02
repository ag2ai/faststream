import asyncio
from uuid import uuid4

import pytest

from faststream import FastStream
from faststream.exceptions import FeatureNotSupportedException, SetupError
from faststream.specification import AsyncAPI
from faststream.zmq import (
    PushPullRouter,
    ReqRepRouter,
    ZMQPattern,
    ZMQRoute,
)
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestPatternSelection(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_mixed_patterns_and_topic_filters(self, with_real: bool) -> None:
        broker = self.get_broker()
        incoming, outgoing = f"inproc://{uuid4()}", f"inproc://{uuid4()}"
        router = self.get_router(outgoing, prefix="app_")
        seen: set[str] = set()
        done = asyncio.Event()

        @broker.router(incoming).subscriber()
        @router.publisher("events.created", bind=True)
        async def handle(name: str, user_id: int) -> str:
            assert (name, user_id) == ("John", 1)
            return "Hi!"

        @router.subscriber("events.", bind=False)
        async def broad(message: str) -> None:
            assert message == "Hi!"
            seen.add("broad")
            if seen == {"broad", "exact"}:
                done.set()

        @router.subscriber("events.created")
        async def exact(message: str) -> None:
            assert message == "Hi!"
            seen.add("exact")
            if seen == {"broad", "exact"}:
                done.set()

        @router.subscriber("other.")
        async def ignored(message: str) -> None:
            pytest.fail(message)

        broker.include_router(router)
        async with self.patch_broker(broker, with_real=with_real) as client:
            await publish_until(
                lambda: client.publish({"name": "John", "user_id": 1}, incoming), done
            )
            if with_real:
                connection = await client.connect()
                assert connection.route(incoming).pattern is ZMQPattern.PUSH_PULL
                assert {
                    r.pattern
                    for r in connection.routes.values()
                    if r.endpoint == outgoing
                } == {ZMQPattern.PUB_SUB}

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_client_pubsub_with_separate_endpoint_and_topic(
        self, with_real: bool, unused_tcp_port: int
    ) -> None:
        endpoint = f"tcp://127.0.0.1:{unused_tcp_port}"
        receiver = self.get_broker()
        sender = self.get_broker()
        done = asyncio.Event()

        @receiver.router(endpoint, pattern=ZMQPattern.PUB_SUB).subscriber(
            "events.", bind=False
        )
        async def handle(message: str) -> None:
            assert message == "hello"
            done.set()

        async with self.patch_broker(receiver, sender, with_real=with_real) as (
            _,
            client,
        ):
            await publish_until(
                lambda: client.publish(
                    "hello", endpoint, topic="events.created", bind=True
                ),
                done,
            )

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_rpc_pattern_on_decorator_and_client(self, with_real: bool) -> None:
        endpoint = f"inproc://{uuid4()}"
        broker = self.get_broker()

        router = broker.router(endpoint, pattern=ZMQPattern.REQ_REP)

        @router.subscriber(bind=True)
        async def handle(message: str) -> str:
            return message + "!"

        publisher = router.publisher(bind=False)
        async with self.patch_broker(broker, with_real=with_real) as client:
            reply = await publisher.request("hello")
            assert await reply.decode() == "hello!"
            response = await client.request("hello", endpoint)
            assert await response.decode() == "hello!"


class TestRouteOptions(ZMQMemoryTestcaseConfig):
    @pytest.mark.parametrize(
        "version",
        (pytest.param("2.6.0", id="v2.6.0"), pytest.param("3.0.0", id="v3.0.0")),
    )
    async def test_schema_and_delayed_routes_with_endpoint_options(
        self, version: str
    ) -> None:
        async def handle(message: str) -> str:
            return message

        incoming, outgoing = "inproc://requests", "inproc://events"
        events = self.get_router(outgoing)
        requests = self.get_router(
            ReqRepRouter,
            incoming,
            handlers=[
                ZMQRoute(
                    handle, publishers=[events.publisher("events.created", bind=True)]
                )
            ],
        )
        broker = self.get_broker(routers=[requests, events])
        events.subscriber("events.", bind=False)(handle)
        schema = FastStream(
            broker, specification=AsyncAPI(schema_version=version)
        ).schema.to_specification()
        assert schema.to_jsonable()["channels"]
        assert {route.pattern for route in broker.config.routes.values()} == {
            ZMQPattern.REQ_REP,
            ZMQPattern.PUB_SUB,
        }

    @pytest.mark.parametrize(
        "option", (pytest.param("pattern", id="pattern"), pytest.param("bind", id="bind"))
    )
    async def test_conflicting_endpoint_options(self, option: str) -> None:
        broker = self.get_broker()
        endpoint = "inproc://conflict"
        router = broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)
        router.subscriber("a", bind=False)
        if option == "pattern":
            broker.router(endpoint, pattern=ZMQPattern.REQ_REP).subscriber()
        else:
            router.subscriber("b", bind=True)
        with pytest.raises(SetupError, match="Conflicting ZeroMQ"):
            _ = broker.specification

    @pytest.mark.parametrize(
        "with_real",
        (
            pytest.param(False, id="memory"),
            pytest.param(True, marks=pytest.mark.connected, id="real"),
        ),
    )
    async def test_same_topic_at_different_endpoints(self, with_real: bool) -> None:
        broker = self.get_broker()
        first, second = f"inproc://{uuid4()}", f"inproc://{uuid4()}"
        seen: dict[str, str] = {}
        done = asyncio.Event()

        @broker.router(first, pattern=ZMQPattern.PUB_SUB).subscriber("events", bind=False)
        async def first_handler(message: str) -> None:
            seen["first"] = message
            if len(seen) == 2:
                done.set()

        @broker.router(second, pattern=ZMQPattern.PUB_SUB).subscriber(
            "events", bind=False
        )
        async def second_handler(message: str) -> None:
            seen["second"] = message
            if len(seen) == 2:
                done.set()

        first_publisher = broker.router(first, pattern=ZMQPattern.PUB_SUB).publisher(
            "events", bind=True
        )
        second_publisher = broker.router(second, pattern=ZMQPattern.PUB_SUB).publisher(
            "events", bind=True
        )
        async with self.patch_broker(broker, with_real=with_real):

            async def send() -> None:
                await first_publisher.publish("one")
                await second_publisher.publish("two")

            await publish_until(send, done)
        assert seen == {"first": "one", "second": "two"}


class TestConnectedPublisherBind(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_publisher_bind_can_be_set_after_subscriber_started(self) -> None:
        broker = self.get_broker()
        endpoint = f"inproc://{uuid4()}"
        done = asyncio.Event()

        @broker.router(endpoint, pattern=ZMQPattern.PUB_SUB).subscriber(
            "events.", bind=False
        )
        async def handle(message: str) -> None:
            assert message == "hello"
            done.set()

        try:
            await broker.start()
            await publish_until(
                lambda: broker.publish(
                    "hello", endpoint, topic="events.created", bind=True
                ),
                done,
            )
        finally:
            await broker.stop()

    @pytest.mark.connected()
    async def test_direct_publish_uses_router_bind_defaults(self) -> None:
        address = "inproc://bound-sub"
        router = self.get_router("bus", subscriber_bind=True, publisher_bind=False)
        broker = self.get_broker(routers=(router,), endpoint_aliases={"bus": address})
        done = asyncio.Event()

        @router.subscriber("events")
        async def handle(body: str) -> None:
            done.set()

        async with broker:
            await broker.start()
            await publish_until(
                lambda: broker.publish("hello", address, topic="events"), done
            )


class TestPublisherBind(ZMQMemoryTestcaseConfig):
    async def test_direct_publish_can_override_router_bind_default(self) -> None:
        address = "inproc://override"
        broker = self.get_broker(
            routers=(self.get_router(address, publisher_bind=False),)
        )
        async with self.patch_broker(broker):
            await broker.publish("hello", address, topic="events", bind=True)
            assert broker.config.route(address).publisher_bind


class TestLiveConfiguration(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    async def test_live_routes_after_fake_publication(self) -> None:
        address = "inproc://temporary"
        async with self.get_broker() as broker:
            connection = await broker.connect()
            async with self.patch_broker(broker, with_real=False):
                await broker.publish("fake", address, topic="x")
            assert address not in connection.routes
            assert address not in broker.config.routes
            receiver = broker.subscriber(address)
            await receiver.start()
            await broker.publish("real", address)
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "real"

    @pytest.mark.connected()
    async def test_dynamic_request_bind_override(self) -> None:
        async with self.get_broker() as broker:
            await broker.start()
            rpc = broker.router(
                "inproc://dynamic-rpc", pattern=ZMQPattern.REQ_REP, publisher_bind=True
            )
            receiver = rpc.subscriber()

            @receiver
            async def echo(body: str) -> str:
                return body

            await receiver.start()
            publisher = rpc.publisher(bind=False)
            response = await publisher.request("first", timeout=1)
            assert await response.decode() == "first"

    @pytest.mark.connected()
    async def test_dynamic_bind_overrides(self) -> None:
        address = "inproc://dynamic-overrides"
        router = self.get_router(PushPullRouter, "jobs")
        publisher = router.publisher(bind=True)
        receiver = router.subscriber(bind=False)
        async with self.get_broker(endpoint_aliases={"jobs": address}) as broker:
            connection = await broker.connect()
            broker.include_router(router)
            assert connection.route(address).publisher_bind
            assert not connection.route(address).subscriber_bind
            connection.socket(address, "publisher")
            connection.socket(address, "subscriber")
            await publisher.start()
            await receiver.start()
            await publisher.publish("test")
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "test"

    @pytest.mark.connected()
    async def test_rejected_publication_preserves_endpoint(self) -> None:
        address = "inproc://jobs"
        async with self.get_broker() as broker:
            publisher = broker.router(
                "inproc://rpc", pattern=ZMQPattern.REQ_REP
            ).publisher()
            with pytest.raises(FeatureNotSupportedException, match="request"):
                await publisher.publish("invalid", address)
            assert address not in broker.config.routes
            await broker.subscriber(address).start()

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "factory",
        (pytest.param(True, id="factory"), pytest.param(False, id="standalone")),
    )
    async def test_dynamic_bind_defaults(self, factory: bool) -> None:
        address = "inproc://dynamic-bind"
        broker = self.get_broker()
        done = asyncio.Event()
        async with broker:
            if factory:
                router = broker.router(
                    address,
                    pattern=ZMQPattern.PUB_SUB,
                    subscriber_bind=True,
                    publisher_bind=False,
                )
            else:
                router = self.get_router(
                    address, subscriber_bind=True, publisher_bind=False
                )
                broker.include_router(router)
            receiver = router.subscriber("orders")

            @receiver
            async def handler(body: str) -> None:
                done.set()

            await receiver.start()
            await publish_until(
                lambda: broker.publish("hello", address, topic="orders"), done
            )
