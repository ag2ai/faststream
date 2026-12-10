from typing import Any

import pytest
from redis.asyncio.client import Pipeline, Redis

from faststream import AckPolicy
from faststream._internal._compat import ExceptionGroup
from faststream._internal.endpoint.subscriber.dispatcher import ConcurrentDispatcher
from faststream.exceptions import SetupError
from faststream.nats import NatsRouter
from faststream.redis import (
    ListSub,
    StreamSub,
    annotations,
)
from faststream.redis.subscriber.usecases import StreamSubscriber
from tests.brokers.base.driver_annotations import DriverAnnotationTestcase

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.redis_cluster()
class TestMisconfigure(RedisClusterTestcaseConfig):
    def test_manual_ack_with_max_workers(self) -> None:
        """`XACK` is per-entry, so acking manually from concurrent tasks cannot conflict.

        The combination used to raise on the direct argument only. Declaring the same
        policy as a router default already reached a concurrent `StreamSubscriber`, because
        `ack_policy` is still `EMPTY` when the subscriber is validated.
        """
        broker = self.get_broker()

        @broker.subscriber(
            stream=StreamSub("stream", group="group", consumer="consumer"),
            ack_policy=AckPolicy.MANUAL,
            max_workers=2,
        )
        async def handle(msg: str) -> None: ...

        (subscriber,) = broker.subscribers
        assert isinstance(subscriber, StreamSubscriber)
        assert isinstance(subscriber.consume_dispatcher, ConcurrentDispatcher)
        assert subscriber.ack_policy is AckPolicy.MANUAL

    def test_manual_ack_with_max_workers_via_router_default(self) -> None:
        """The router-default path reaches the same subscriber, and always did."""
        router = self.get_router(ack_policy=AckPolicy.MANUAL)

        @router.subscriber(
            stream=StreamSub("stream", group="group", consumer="consumer"),
            max_workers=2,
        )
        async def handle(msg: str) -> None: ...

        broker = self.get_broker()
        broker.include_router(router)

        (subscriber,) = broker.subscribers
        assert isinstance(subscriber, StreamSubscriber)
        assert isinstance(subscriber.consume_dispatcher, ConcurrentDispatcher)
        assert subscriber.ack_policy is AckPolicy.MANUAL

    @pytest.mark.nats()
    def test_use_only_redis_router(self) -> None:
        broker = self.get_broker()
        router: Any = NatsRouter()

        with pytest.raises(SetupError):
            broker.include_router(router)

        routers: list[Any] = [self.get_router(), NatsRouter()]

        with pytest.raises(SetupError):
            broker.include_routers(*routers)

    @pytest.mark.parametrize(
        "destination",
        (
            pytest.param({"list": ListSub("list", batch=True)}, id="list"),
            pytest.param({"stream": StreamSub("stream", batch=True)}, id="stream"),
        ),
    )
    def test_max_workers_ignored_by_batch(self, destination: dict[str, Any]) -> None:
        broker = self.get_broker()

        with pytest.warns(
            RuntimeWarning, match="`max_workers` option is ignored"
        ) as record:
            broker.subscriber(**destination, max_workers=2)

        # the warning points at the line that registered the subscriber
        assert [w.filename for w in record if "max_workers" in str(w.message)] == [
            __file__
        ]


@pytest.mark.redis_cluster()
class TestDriverAnnotations(RedisClusterMemoryTestcaseConfig, DriverAnnotationTestcase):
    driver_class = Redis
    driver_path = "redis.asyncio.client.Redis"
    context_annotation = annotations.Redis
    annotation_import = "from faststream.redis.annotations import Redis"

    @pytest.mark.asyncio()
    async def test_every_driver_class_argument_is_reported(self) -> None:
        broker = self.get_broker(apply_types=True)

        @broker.subscriber("test")
        async def handler(redis: Redis, pipe: Pipeline) -> None: ...  # type: ignore[type-arg]  # the bare driver generic is the mistake under test

        with pytest.raises(ExceptionGroup) as excinfo:
            async with self.patch_broker(broker):
                pass

        assert (
            excinfo.value.message == "`handler` has arguments FastStream cannot inject."
        )
        assert [str(e).splitlines()[0] for e in excinfo.value.exceptions] == [
            (
                "`redis` is annotated with `redis.asyncio.client.Redis`,"
                " which FastStream cannot inject."
            ),
            (
                "`pipe` is annotated with `redis.asyncio.client.Pipeline`,"
                " which FastStream cannot inject."
            ),
        ]
