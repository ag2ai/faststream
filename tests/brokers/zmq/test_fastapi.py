import asyncio
from typing import Annotated, Any

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from faststream import Depends as StreamDepends
from faststream.exceptions import SetupError
from faststream.zmq import ReqRepRouter, ZMQPattern
from faststream.zmq.fastapi import ZMQRouter
from tests.brokers.base.fastapi import FastAPIDependenciesTestcase
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig, ZMQMemoryTestcaseConfig

pytestmark = [pytest.mark.zmq]


class TestDependencies(ZMQMemoryTestcaseConfig, FastAPIDependenciesTestcase):
    router_class = ZMQRouter

    def dependency_subscriber(self, router: ZMQRouter, queue: str, **options: Any) -> Any:
        rpc = self.get_router(ReqRepRouter, queue)
        router.include_router(rpc)
        return rpc.subscriber(**options)


def suffix() -> str:
    return "!"


class TestApplicationIntegration(ZMQMemoryTestcaseConfig):
    @pytest.mark.asyncio()
    async def test_http_dependencies_and_zmq(self) -> None:
        router = self.get_fastapi_router(endpoint_aliases={"rpc": "inproc://fastapi-rpc"})
        app = FastAPI()

        rpc = self.get_router(ReqRepRouter, "rpc")

        @rpc.subscriber()
        async def handle(value: str, ending: Annotated[str, Depends(suffix)]) -> str:
            return value + ending

        router.include_router(rpc)

        @router.post("/request")
        async def request(value: str) -> str:
            response = await router.broker.request(value, "rpc")
            body = await response.decode()
            assert isinstance(body, str)
            return body

        app.include_router(router)
        app.dependency_overrides[suffix] = lambda: "?"
        async with self.patch_broker(router.broker):
            with TestClient(app) as client:
                assert (
                    client.post("/request", params={"value": "hello"}).json() == "hello?"
                )
                assert client.get("/asyncapi.json").json()["asyncapi"] == "3.0.0"
            handle.mock.assert_called_once_with("hello")


class TestConnectedApplicationIntegration(ZMQConnectedTestcaseConfig):
    @pytest.mark.connected()
    def test_real_lifespan(self, endpoint: str) -> None:
        context = self.context
        router = self.get_fastapi_router(endpoint_aliases={"a": endpoint})
        app = FastAPI()
        received = asyncio.Event()
        bodies: list[str] = []

        @router.subscriber("a")
        async def handle(value: str) -> None:
            bodies.append(value)
            received.set()

        @router.post("/send")
        async def send(value: str) -> str:
            await router.broker.publish(value, "a")
            await asyncio.wait_for(received.wait(), 2)
            return "ok"

        app.include_router(router)
        with TestClient(
            app, backend_options={"loop_factory": asyncio.SelectorEventLoop}
        ) as client:
            assert client.get("/asyncapi").status_code == 200
            assert endpoint in client.get("/asyncapi.yaml").text
            assert client.get("/asyncapi.json").json()["channels"]
            assert client.post("/send", params={"value": "hello"}).json() == "ok"
        assert bodies == ["hello"]
        assert not context.closed
        socket = context.socket(7)
        socket.bind(endpoint)
        socket.close(0)

    @pytest.mark.connected()
    @pytest.mark.parametrize(
        "include_first",
        (pytest.param(False, id="include-last"), pytest.param(True, id="include-first")),
    )
    def test_included_dependencies(self, include_first: bool) -> None:
        seen: list[str] = []

        def authorize() -> None:
            seen.append("authorized")

        def validate() -> None:
            seen.append("validated")

        def check_router() -> None:
            seen.append("router")

        def check_subscriber() -> None:
            seen.append("subscriber")

        router = self.get_fastapi_router(dependencies=[Depends(authorize)])
        rpc = self.get_router(
            ReqRepRouter, "inproc://dependencies", dependencies=[Depends(check_router)]
        )

        if include_first:
            router.include_router(rpc, dependencies=[Depends(validate)])

        @rpc.subscriber(dependencies=[Depends(check_subscriber)])
        async def echo(body: str) -> str:
            seen.append(body)
            return body

        if not include_first:
            router.include_router(rpc, dependencies=[Depends(validate)])

        @router.post("/request")
        async def request() -> str:
            response = await router.broker.request("hello", rpc.endpoint, timeout=1)
            return str(await response.decode())

        app = FastAPI()
        app.include_router(router)
        with TestClient(
            app, backend_options={"loop_factory": asyncio.SelectorEventLoop}
        ) as client:
            assert client.post("/request").json() == "hello"
        assert seen == [
            "authorized",
            "authorized",
            "validated",
            "router",
            "subscriber",
            "hello",
        ]

    @pytest.mark.connected()
    def test_no_interactive_actions(self) -> None:
        router = self.get_fastapi_router()
        app = FastAPI()
        app.include_router(router)
        with TestClient(
            app, backend_options={"loop_factory": asyncio.SelectorEventLoop}
        ) as client:
            assert "AsyncApiTryItPlugin" not in client.get("/asyncapi").text
            assert client.post("/asyncapi/try", json={}).status_code == 404


class TestHandlerDependencies(ZMQMemoryTestcaseConfig):
    @pytest.mark.asyncio()
    async def test_dependency_iterator_on_fallback(self) -> None:
        seen: list[str] = []

        def check_router() -> None:
            seen.append("router")

        def authorize() -> None:
            seen.append("authorized")

        def check_handler() -> None:
            seen.append("handler")

        router = self.get_fastapi_router(
            dependencies=[Depends(check_router, use_cache=False)]
        )
        address = "inproc://fallback"
        subscriber = router.subscriber(address, dependencies=iter([Depends(authorize)]))

        @subscriber(filter=lambda _: False)
        async def skipped(body: str) -> None:
            pytest.fail(body)

        @subscriber(dependencies=[Depends(check_handler)])
        async def fallback(body: str) -> None:
            seen.append(body)

        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker):
            await router.broker.publish("hello", address)
        assert seen == ["router", "authorized", "handler", "hello"]

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        "deny_first",
        (pytest.param(True, id="deny-first"), pytest.param(False, id="allow-first")),
    )
    async def test_factory_dependencies(self, deny_first: bool) -> None:
        seen: list[str] = []

        def authorize() -> None:
            seen.append("router")
            if deny_first:
                raise PermissionError

        def deny() -> None:
            seen.append("subscriber")
            raise PermissionError

        router = self.get_fastapi_router(dependencies=[Depends(authorize)])
        rpc = router.broker.router("inproc://factory", pattern=ZMQPattern.REQ_REP)

        @rpc.subscriber(dependencies=[Depends(deny)])
        async def echo(body: str) -> str:
            seen.append(body)
            return body

        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker):
            with pytest.raises(asyncio.TimeoutError):
                await router.broker.request("private", rpc.endpoint, timeout=0.1)
        assert seen == (["router"] if deny_first else ["router", "subscriber"])

    @pytest.mark.asyncio()
    async def test_attached_router_dependencies(self) -> None:
        seen: list[str] = []

        def authorize() -> None:
            seen.append("authorized")

        def deny() -> None:
            seen.append("denied")
            raise PermissionError

        router = self.get_fastapi_router(dependencies=[Depends(authorize)])
        rpc = router.broker.router("inproc://attached", pattern=ZMQPattern.REQ_REP)

        @rpc.subscriber()
        async def echo(body: str) -> str:
            seen.append(body)
            return body

        router.include_router(rpc, dependencies=[Depends(deny)])
        router.include_router(rpc)
        with pytest.raises(SetupError, match="first including"):
            router.include_router(rpc, dependencies=[Depends(authorize)])
        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker):
            with pytest.raises(asyncio.TimeoutError):
                await router.broker.request("private", rpc.endpoint, timeout=0.1)
        assert seen == ["authorized", "denied"]

    @pytest.mark.asyncio()
    async def test_dependency_denial(self) -> None:
        seen: list[str] = []

        def deny() -> None:
            seen.append("denied")
            raise PermissionError

        router = self.get_fastapi_router()
        rpc = self.get_router(ReqRepRouter, "inproc://protected")

        @rpc.subscriber(dependencies=[Depends(deny)])
        async def echo(body: str) -> str:
            seen.append(body)
            return body

        router.include_router(rpc)
        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker):
            with pytest.raises(asyncio.TimeoutError):
                await router.broker.request("private", rpc.endpoint, timeout=0.1)
        assert seen == ["denied"]

    @pytest.mark.asyncio()
    async def test_incompatible_depends(self) -> None:
        router = self.get_fastapi_router()
        rpc = self.get_router(
            ReqRepRouter, "inproc://wrong-deps", dependencies=[StreamDepends(suffix)]
        )

        @rpc.subscriber()
        async def echo(body: str) -> str:
            return body

        router.include_router(rpc)
        with pytest.raises(SetupError, match=r"fastapi\.Depends"):
            async with self.patch_broker(router.broker):
                pass

    @pytest.mark.asyncio()
    async def test_stacked_dependencies(self) -> None:
        seen: list[str] = []

        def authorize_first() -> None:
            seen.append("first")

        def authorize_second() -> None:
            seen.append("second")

        router = self.get_fastapi_router()
        first = self.get_router(
            ReqRepRouter, "inproc://first", dependencies=[Depends(authorize_first)]
        )
        second = self.get_router(
            ReqRepRouter, "inproc://second", dependencies=[Depends(authorize_second)]
        )

        @first.subscriber()
        @second.subscriber()
        async def echo(body: str) -> str:
            return body

        router.include_router(first)
        router.include_router(second)
        app = FastAPI()
        app.include_router(router)
        async with self.patch_broker(router.broker):
            for rpc in (first, second):
                response = await router.broker.request("hello", rpc.endpoint, timeout=1)
                assert await response.decode() == "hello"
            assert echo.mock.call_count == 2
        assert seen == ["first", "second"]
