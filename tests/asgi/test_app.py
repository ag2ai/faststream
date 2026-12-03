"""ASGI-specific logic that does not depend on a concrete broker.

These tests exercise routing, the AsyncAPI docs/JSON endpoints, the ASGI
handler decorators and dependency injection directly — no broker is required,
so they run once instead of being inherited by every broker test case. Broker
behaviour (message delivery, healthchecks, try-it-out dispatch) lives in
``AsgiTestcase`` and is still parametrized per broker.
"""

from collections.abc import Callable
from typing import Annotated, Any, NewType
from unittest.mock import MagicMock

import pytest
from fast_depends import Depends, Provider
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from faststream import FastStream
from faststream._internal.context import Context, ContextRepo
from faststream.annotations import (
    FastStream as FastStreamAnnotation,
    Logger,
)
from faststream.asgi import (
    AsgiFastStream,
    AsgiResponse,
    AsyncAPIRoute,
    Request,
    get,
    post,
)
from faststream.asgi.params import Header, Query
from faststream.asgi.response import JSONResponse
from faststream.asgi.types import ASGIApp, Scope
from faststream.rabbit import RabbitBroker
from faststream.specification import AsyncAPI


def test_not_found() -> None:
    client = TestClient(AsgiFastStream())
    response = client.get("/")
    assert response.status_code == 404


def test_ws_not_found() -> None:
    client = TestClient(AsgiFastStream())
    with (
        pytest.raises(WebSocketDisconnect),
        client.websocket_connect("/ws"),
    ):  # raises error
        pass


def test_asyncapi_asgi() -> None:
    app = AsgiFastStream(specification=AsyncAPI(), asyncapi_path="/docs")

    client = TestClient(app)
    response = client.get("/docs")
    assert response.status_code == 200, response
    assert response.text


def test_asyncapi_json_default_path() -> None:
    app = AsgiFastStream(specification=AsyncAPI(), asyncapi_path="/docs")

    client = TestClient(app)
    response = client.get("/docs.json")
    assert response.status_code == 200, response
    assert response.headers["content-type"] == "application/json"
    assert response.json() == app.schema.to_specification().to_jsonable()


def test_asyncapi_json_path_strips_trailing_slash() -> None:
    app = AsgiFastStream(specification=AsyncAPI(), asyncapi_path="/docs/")

    client = TestClient(app)
    assert client.get("/docs.json").status_code == 200


def test_asyncapi_json_custom_path() -> None:
    app = AsgiFastStream(
        specification=AsyncAPI(),
        asyncapi_path=AsyncAPIRoute("/docs", asyncapi_json_path="/openapi.json"),
    )

    client = TestClient(app)
    response = client.get("/openapi.json")
    assert response.status_code == 200, response
    assert response.json() == app.schema.to_specification().to_jsonable()

    # the default derived path is not registered when overridden
    assert client.get("/docs.json").status_code == 404


def test_asyncapi_json_disabled() -> None:
    app = AsgiFastStream(
        specification=AsyncAPI(),
        asyncapi_path=AsyncAPIRoute("/docs", asyncapi_json_path=None),
    )

    client = TestClient(app)
    # docs HTML is still served
    assert client.get("/docs").status_code == 200
    # but the JSON endpoint is not registered
    assert client.get("/docs.json").status_code == 404


@pytest.mark.asyncio()
async def test_async_context_manager(mock: MagicMock) -> None:
    app = AsgiFastStream(
        MagicMock(spec=RabbitBroker),
        on_startup=[mock.on],
        on_shutdown=[mock.off],
    )

    async with app as context_app:
        assert context_app is app

    mock.on.assert_called_once()
    mock.off.assert_called_once()


@pytest.mark.parametrize(
    ("decorator", "client_method"),
    (
        pytest.param(get, "get", id="get"),
        pytest.param(post, "post", id="post"),
    ),
)
def test_decorators(decorator: Callable[..., ASGIApp], client_method: str) -> None:
    @decorator
    async def some_handler(scope: Scope) -> AsgiResponse:
        return AsgiResponse(body=b"test", status_code=200)

    app = AsgiFastStream(asgi_routes=[("/test", some_handler)])

    client = TestClient(app)
    response = getattr(client, client_method)("/test")
    assert response.status_code == 200
    assert response.text == "test"


@pytest.mark.parametrize(
    ("decorator", "client_method"),
    (
        pytest.param(get, "get", id="get"),
        pytest.param(post, "post", id="post"),
    ),
)
def test_context_injected(decorator: Callable[..., ASGIApp], client_method: str) -> None:
    @decorator
    async def some_handler(
        request: Request, logger: Logger, app: FastStreamAnnotation
    ) -> AsgiResponse:
        return AsgiResponse(
            body=f"{request.__class__.__name__} {logger.__class__.__name__} {app.__class__.__name__}".encode(),
            status_code=200,
        )

    app = AsgiFastStream(asgi_routes=[("/test", some_handler)])

    client = TestClient(app)
    response = getattr(client, client_method)("/test")
    assert response.status_code == 200
    assert response.text == "AsgiRequest Logger AsgiFastStream"


@pytest.mark.parametrize(
    ("decorator", "client_method"),
    (
        pytest.param(get, "get", id="get"),
        pytest.param(post, "post", id="post"),
    ),
)
def test_fast_depends_injected(
    decorator: Callable[..., ASGIApp], client_method: str
) -> None:
    def get_string() -> str:
        return "test"

    @decorator
    async def some_handler(string: str = Depends(get_string)) -> AsgiResponse:
        return AsgiResponse(body=string.encode(), status_code=200)

    app = AsgiFastStream(asgi_routes=[("/test", some_handler)])

    client = TestClient(app)
    response = getattr(client, client_method)("/test")
    assert response.status_code == 200
    assert response.text == "test"


def test_handler_uses_app_dependency_provider() -> None:
    """ASGI handlers resolve dependencies from the app's provider."""
    provider = Provider()
    Dep = NewType("Dep", str)
    seen: list[str] = []

    @get
    async def handle(dep: Annotated[Dep, Depends(Dep)]) -> AsgiResponse:
        seen.append(dep)
        return AsgiResponse(b"ok")

    app = AsgiFastStream(provider=provider, asgi_routes=[("/dep", handle)])

    with provider.scope(Dep, lambda: "mock dep"):
        client = TestClient(app)
        response = client.get("/dep")

    assert response.status_code == 200
    assert seen == ["mock dep"]


@pytest.mark.parametrize(
    "dependency",
    (
        pytest.param(Query(), id="query"),
        pytest.param(Header(), id="header"),
    ),
)
def test_validation_error_handled(dependency: Context) -> None:
    @get
    async def some_handler(dep: Any = dependency) -> AsgiResponse:
        return AsgiResponse(status_code=200)

    app = AsgiFastStream(asgi_routes=[("/test", some_handler)])

    client = TestClient(app)
    response = client.get("/test")
    assert response.status_code == 422
    assert response.text == "Validation error"


@pytest.mark.parametrize(
    ("query", "expected"),
    (
        pytest.param(
            "name=Anna+Vanna&name=A%2BB",
            {"name": ["Anna Vanna", "A+B"]},
            id="ascii",
        ),
        pytest.param(
            "name=%C3%A9&name=%E6%9D%B1%E4%BA%AC",
            {"name": ["\u00e9", "\u6771\u4eac"]},
            id="utf8-values",
        ),
        pytest.param("%C3%A9=value", {"\u00e9": ["value"]}, id="utf8-key"),
    ),
)
def test_correct_encode_query_params(query: str, expected: dict[str, list[str]]) -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3344."""

    @get
    async def handler(request: Request) -> AsgiResponse:
        return JSONResponse(request.query_params)

    client = TestClient(AsgiFastStream(asgi_routes=[("/test", handler)]))
    response = client.get(f"/test?{query}")
    assert response.status_code == 200
    assert response.json() == expected


def test_dependency_provider_is_preserved() -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3349."""
    provider = Provider()
    app = FastStream(provider=provider)
    assert app.as_asgi().config.provider is provider


def test_custom_context_is_preserved() -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3349."""
    context = ContextRepo()
    context.set_global("key", "value")

    @get
    async def handler(key: Annotated[str, Context()]) -> AsgiResponse:
        return AsgiResponse(key.encode())

    app = FastStream(context=context)
    client = TestClient(app.as_asgi(asgi_routes=[("/test", handler)]))
    assert client.get("/test").text == "value"


def test_disabled_serializer_is_preserved() -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3349."""
    app = FastStream(serializer=None)
    assert app.as_asgi().config.serializer is None


def test_unavailability_head_method_in_post_handler() -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3348."""

    @post
    async def some_handler(scope: Scope) -> AsgiResponse:
        return AsgiResponse(body=b"test", status_code=200)

    app = AsgiFastStream(asgi_routes=[("/test", some_handler)])

    client = TestClient(app)
    response = client.head("/test")
    assert response.status_code == 405
    assert response.headers["Allow"] == "POST"
