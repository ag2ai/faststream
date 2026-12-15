from typing import Any
from unittest.mock import MagicMock

import pytest

from faststream import Path
from faststream.redis import RedisPublisher, RedisRoute
from tests.brokers.base.router import RouterLocalTestcase, RouterTestcase

from .basic import RedisClusterMemoryTestcaseConfig, RedisClusterTestcaseConfig


@pytest.mark.connected()
@pytest.mark.redis_cluster()
class TestRouter(RedisClusterTestcaseConfig, RouterTestcase):
    route_class = RedisRoute
    publisher_class = RedisPublisher


@pytest.mark.redis_cluster()
class TestRouterLocal(RedisClusterMemoryTestcaseConfig, RouterLocalTestcase):
    route_class = RedisRoute
    publisher_class = RedisPublisher

    @pytest.mark.parametrize(
        "prefix",
        (pytest.param("", id="plain"), pytest.param("test.", id="prefixed")),
    )
    async def test_router_path(self, prefix: str, mock: MagicMock) -> None:
        broker = self.get_broker(apply_types=True)
        router = self.get_router(prefix=prefix)

        @router.subscriber("in.{name}.{id}")
        async def handler(name: str = Path(), id: int = Path("id")) -> None:
            mock(name=name, id=id)

        broker.include_router(router)
        async with self.patch_broker(broker) as br:
            await br.request("", f"{prefix}in.john.2")

        mock.assert_called_once_with(name="john", id=2)

    async def test_delayed_handler_path(self, mock: MagicMock) -> None:
        broker = self.get_broker(apply_types=True)

        async def handler(name: str = Path(), id: int = Path("id")) -> None:
            mock(name=name, id=id)

        router = self.get_router(
            handlers=(RedisRoute(handler, channel="in.{name}.{id}"),)
        )
        broker.include_router(router)
        async with self.patch_broker(broker) as br:
            await br.request("", "in.john.2")

        mock.assert_called_once_with(name="john", id=2)

    @pytest.mark.parametrize(
        "transport",
        (
            pytest.param("channel", id="channel"),
            pytest.param("list", id="list"),
            pytest.param("stream", id="stream"),
        ),
    )
    async def test_delayed_handler_with_prefix(
        self, queue: str, transport: str, mock: MagicMock
    ) -> None:
        broker = self.get_broker()

        async def handler(body: str) -> None:
            mock(body)

        destination: dict[str, Any] = {transport: queue}
        prefixed: dict[str, Any] = {transport: "test_" + queue}
        route = RedisRoute(handler, **destination)
        broker.include_router(self.get_router(prefix="test_", handlers=(route,)))
        async with self.patch_broker(broker) as br:
            await br.publish("hello", **prefixed)

        mock.assert_called_once_with("hello")
