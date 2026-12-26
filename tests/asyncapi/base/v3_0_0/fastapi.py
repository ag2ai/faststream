from collections import deque
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Annotated, Any, Literal

import pytest
from dirty_equals import IsStr
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, PlainSerializer
from typing_extensions import TypedDict

from tests.asyncapi.base.serialization import resolve_local_ref

if TYPE_CHECKING:
    from tests.asyncapi.base.serialization import Opaque as Unavailable


class PublicResult(BaseModel):
    value: str = Field(serialization_alias="publicValue")


class Payment(TypedDict):
    total: Decimal


@dataclass
class Invoice:
    amount: Decimal
    duration: timedelta


class Price(BaseModel):
    amount: Decimal


Success = Literal["ok"] | Literal["success"]  # ruff: ignore[unnecessary-literal-union]


class Status(Enum):
    OK = "ok"


class EventTime(BaseModel):
    model_config = ConfigDict(ser_json_temporal="milliseconds")
    timestamp: datetime = Field(serialization_alias="eventTime")


SerializedInt = Annotated[int, PlainSerializer(str, return_type=str)]


class FastAPITestCase:
    is_fastapi = True
    dependency_builder: Any = staticmethod(Depends)

    router_class: Any
    broker_wrapper: Any

    @pytest.fixture()
    def router(self) -> Any:
        return self.router_class(schema_url="/asyncapi_schema")

    @asynccontextmanager
    async def _serve_schema(self, router: Any) -> AsyncGenerator[dict[str, Any], None]:
        app = FastAPI()
        app.include_router(router)

        async with self.broker_wrapper(router.broker, connect_only=True):
            with TestClient(app) as client:
                response = client.get("/asyncapi_schema.json")
                response.raise_for_status()
                yield response.json()

    @pytest.mark.asyncio()
    async def test_reply_address_description(self, router: Any) -> None:
        @router.subscriber(
            "requests", title="RPC", reply_address_description="Caller inbox"
        )
        async def handler(msg: str) -> str: ...

        async with self._serve_schema(router) as schema:
            reply = schema["operations"]["RPC"]["reply"]
            address = reply.get("address", schema["channels"]["RPC:Reply"])
            assert address["description"] == "Caller inbox"

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("by_alias", "key"),
        (
            pytest.param(True, "publicValue", id="alias"),
            pytest.param(False, "value", id="field"),
        ),
    )
    async def test_reply_response_model(
        self, router: Any, by_alias: bool, key: str
    ) -> None:
        @router.subscriber(
            "requests",
            title="RPC",
            response_model=PublicResult,
            response_model_by_alias=by_alias,
        )
        async def handler(msg: str) -> dict[str, str]: ...

        async with self._serve_schema(router) as schema:
            components = schema["components"]
            assert components["messages"]["RPC:Reply:Message"]["payload"] == {
                "$ref": "#/components/schemas/PublicResult",
            }
            assert set(components["schemas"]["PublicResult"]["properties"]) == {key}

    @pytest.mark.asyncio()
    async def test_reply_response_model_collection(self, router: Any) -> None:
        @router.subscriber("requests", title="RPC", response_model=list[PublicResult])
        async def handler(msg: str) -> Any: ...

        async with self._serve_schema(router) as schema:
            schemas = schema["components"]["schemas"]
            assert schemas["RPC:Reply:Message:Payload"]["items"] == {
                "$ref": "#/components/schemas/PublicResult",
            }
            assert "PublicResult" in schemas

    @pytest.mark.asyncio()
    async def test_reply_serialized_timestamps(self, router: Any) -> None:
        @router.subscriber("inferred", title="Inferred")
        async def inferred(msg: str) -> EventTime: ...

        @router.subscriber(
            "explicit",
            title="Explicit",
            response_model=EventTime,
            response_model_by_alias=False,
        )
        async def explicit(msg: str) -> EventTime: ...

        async with self._serve_schema(router) as schema:
            messages = schema["components"]["messages"]
            for operation, field in (
                ("Inferred", "eventTime"),
                ("Explicit", "timestamp"),
            ):
                payload = messages[f"{operation}:Reply:Message"]["payload"]
                schema = resolve_local_ref(schema, payload["$ref"])
                assert schema["properties"][field]["type"] == "number"

    @pytest.mark.asyncio()
    async def test_reply_inferred_and_disabled_response_model(self, router: Any) -> None:
        @router.subscriber("inferred", title="Inferred", response_model_by_alias=False)
        async def inferred(msg: str) -> PublicResult: ...

        @router.subscriber("unknown", title="Unknown", response_model=None)
        async def unknown(msg: str) -> PublicResult: ...

        @router.subscriber("empty", title="Empty")
        async def empty(msg: str) -> None: ...

        async with self._serve_schema(router) as schema:
            messages = schema["components"]["messages"]
            assert messages["Unknown:Reply:Message"]["payload"] == {}
            assert messages["Inferred:Reply:Message"]["payload"] == {
                "$ref": "#/components/schemas/PublicResult",
            }
            assert messages["Empty:Reply:Message"]["payload"] == {"type": "null"}
            assert set(schema["components"]["schemas"]["PublicResult"]["properties"]) == {
                "publicValue"
            }

    @pytest.mark.asyncio()
    async def test_inferred_reply_uses_generic_encoder(self, router: Any) -> None:
        @router.subscriber("requests", title="RPC")
        async def handler(msg: str) -> SerializedInt:
            return 42

        @router.subscriber("amount", title="Amount")
        async def amount(msg: str) -> Annotated[Decimal, Field(description="Price")]: ...

        async with self._serve_schema(router) as schema:
            schemas = schema["components"]["schemas"]
            assert schemas["RPC:Reply:Message:Payload"]["type"] == "integer"
            schema = schemas["Amount:Reply:Message:Payload"]
            assert schema["type"] == "number"
            assert schema["description"] == "Price"

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("annotation", "value", "inferred", "explicit", "item_type"),
        (
            pytest.param(list[SerializedInt], 42, 42, "42", "integer", id="serializer"),
            pytest.param(
                list[Decimal], Decimal("2.25"), 2.25, "2.25", "number", id="decimal"
            ),
            pytest.param(
                list[timedelta],
                timedelta(seconds=12),
                12.0,
                "PT12S",
                "number",
                id="duration",
            ),
        ),
    )
    async def test_reply_collection_encoding(
        self,
        router: Any,
        annotation: Any,
        value: Any,
        inferred: Any,
        explicit: str,
        item_type: str,
    ) -> None:
        @router.subscriber("inferred", title="Inferred")
        async def infer(msg: str) -> annotation:
            return [value]

        @router.subscriber("explicit", title="Explicit", response_model=annotation)
        async def model(msg: str) -> annotation:
            return [value]

        async with self._serve_schema(router) as schema:
            for name, expected in (("inferred", inferred), ("explicit", explicit)):
                response = await router.broker.request("hello", name)
                assert await response.decode() == [expected]

            schemas = schema["components"]["schemas"]
            assert schemas["Inferred:Reply:Message:Payload"]["items"]["type"] == item_type
            assert schemas["Explicit:Reply:Message:Payload"]["items"]["type"] == "string"

    @pytest.mark.asyncio()
    async def test_inferred_reply_nested_encoding(self, router: Any) -> None:
        @router.subscriber("requests", title="RPC")
        async def handler(msg: str) -> tuple[Invoice, Payment, deque[Decimal], Price]:
            amount = Decimal("2.25")
            return (
                Invoice(amount, timedelta(seconds=12)),
                {"total": amount},
                deque([amount]),
                Price(amount=amount),
            )

        async with self._serve_schema(router) as schema:
            response = await router.broker.request("hello", "requests")
            assert await response.decode() == [
                {"amount": 2.25, "duration": 12.0},
                {"total": 2.25},
                [2.25],
                {"amount": "2.25"},
            ]

            schemas = schema["components"]["schemas"]
            assert schemas["Invoice"]["properties"]["amount"]["type"] == "number"
            assert schemas["Invoice"]["properties"]["duration"]["type"] == "number"
            assert schemas["Payment"]["properties"]["total"]["type"] == "number"
            items = schemas["RPC:Reply:Message:Payload"]["prefixItems"]
            assert items[2]["items"]["type"] == "number"
            assert schemas["Price"]["properties"]["amount"]["type"] == "string"

    @pytest.mark.asyncio()
    async def test_reply_content_type(self, router: Any) -> None:
        @router.subscriber("inferred", title="Inferred")
        async def inferred(msg: str) -> timedelta:
            return timedelta(seconds=12)

        @router.subscriber("explicit", title="Explicit", response_model=timedelta)
        async def explicit(msg: str) -> timedelta:
            return timedelta(seconds=12)

        @router.subscriber("optional", title="Optional")
        async def optional(msg: str) -> str | None:
            return "ok"

        @router.subscriber("status", title="Status")
        async def status(msg: str) -> Success:
            return "ok"

        async with self._serve_schema(router) as schema:
            for name in ("Inferred", "Explicit", "Optional", "Status"):
                response = await router.broker.request("hello", name.lower())
                message = schema["components"]["messages"][f"{name}:Reply:Message"]
                assert (
                    message.get("contentType", schema["defaultContentType"])
                    == response.content_type
                )

    @pytest.mark.asyncio()
    @pytest.mark.parametrize(
        ("annotation", "value", "expected"),
        (
            pytest.param(Decimal, Decimal("2.25"), "2.25", id="decimal"),
            pytest.param(list[Decimal], [Decimal("2.25")], ["2.25"], id="collection"),
            pytest.param(timedelta, timedelta(seconds=12), "PT12S", id="duration"),
            pytest.param(
                datetime,
                datetime(2026, 1, 1, tzinfo=UTC),
                "2026-01-01T00:00:00Z",
                id="datetime",
            ),
            pytest.param(Status, Status.OK, "ok", id="enum"),
        ),
    )
    async def test_direct_broker_reply_encoding(
        self, router: Any, annotation: Any, value: Any, expected: Any
    ) -> None:
        @router.broker.subscriber("requests", title="RPC")
        async def handler(msg: str) -> annotation:
            return value

        async with self._serve_schema(router) as schema:
            message = schema["components"]["messages"]["RPC:Reply:Message"]
            response = await router.broker.request("hello", "requests")
            assert await response.decode() == expected
            assert (
                message.get("contentType", schema["defaultContentType"])
                == response.content_type
            )

            schema = resolve_local_ref(schema, message["payload"]["$ref"])
            if annotation == list[Decimal]:
                schema = schema["items"]
            assert schema["type"] == "string"

    @pytest.mark.asyncio()
    async def test_reply_on_router_broker(self, router: Any) -> None:
        @router.broker.subscriber("requests", title="RPC")
        async def handler(msg: str) -> PublicResult: ...

        async with self._serve_schema(router) as schema:
            assert schema["components"]["messages"]["RPC:Reply:Message"]["payload"] == {
                "$ref": "#/components/schemas/PublicResult",
            }

    @pytest.mark.asyncio()
    async def test_reply_unresolved_annotation(self, router: Any) -> None:
        @router.subscriber("requests", title="RPC")
        async def handler(msg: str) -> "Unavailable": ...

        async with self._serve_schema(router) as schema:
            assert schema["components"]["messages"]["RPC:Reply:Message"]["payload"] == {}

    @pytest.mark.asyncio()
    async def test_reply_preserves_annotation_metadata(self, router: Any) -> None:
        @router.subscriber("requests", title="RPC")
        async def handler(
            msg: Annotated[str, "customer name"],
        ) -> Annotated[int, "customer number"]:
            return len(msg)

        @router.subscriber("forward", title="Forward")
        async def forward(msg: str) -> "PublicResult": ...

        async with self._serve_schema(router) as schema:
            components = schema["components"]
            assert components["schemas"]["RPC:Reply:Message:Payload"]["type"] == "integer"
            assert components["messages"]["Forward:Reply:Message"]["payload"] == {
                "$ref": "#/components/schemas/PublicResult"
            }

    @pytest.mark.asyncio()
    async def test_fastapi_full_information(self) -> None:
        broker = self.router_class(
            protocol="custom",
            protocol_version="1.1.1",
            description="Test broker description",
            schema_url="/asyncapi_schema",
            specification_tags=[{"name": "test"}],
        )

        app = FastAPI(
            title="CustomApp",
            version="1.1.1",
            description="Test description",
            contact={"name": "support", "url": "https://support.com"},
            license_info={"name": "some", "url": "https://some.com"},
        )
        app.include_router(broker)

        async with self._serve_schema(router) as schema:
            assert schema == {
                "asyncapi": "3.0.0",
                "channels": {},
                "components": {"messages": {}, "schemas": {}},
                "defaultContentType": "application/json",
                "info": {
                    "contact": {
                        "name": "support",
                        "url": IsStr(regex=r"https\:\/\/support\.com\/?"),
                    },
                    "description": "Test description",
                    "license": {
                        "name": "some",
                        "url": IsStr(regex=r"https\:\/\/some\.com\/?"),
                    },
                    "title": "CustomApp",
                    "version": "1.1.1",
                },
                "operations": {},
                "servers": {
                    "development": {
                        "description": "Test broker description",
                        "host": IsStr(),
                        "pathname": IsStr(),
                        "protocol": "custom",
                        "protocolVersion": "1.1.1",
                        "tags": [{"name": "test"}],
                    },
                },
            }
