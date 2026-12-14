from datetime import datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any

import pytest
from dirty_equals import IsStr
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, PlainSerializer

from faststream.specification import AsyncAPI
from tests.asyncapi.base.serialization import resolve_local_ref

if TYPE_CHECKING:
    from tests.asyncapi.base.serialization import Opaque as Unavailable


class PublicResult(BaseModel):
    value: str = Field(serialization_alias="publicValue")


class EventTime(BaseModel):
    model_config = ConfigDict(ser_json_temporal="milliseconds")
    timestamp: datetime = Field(serialization_alias="eventTime")


SerializedInt = Annotated[int, PlainSerializer(str, return_type=str)]


class FastAPITestCase:
    is_fastapi = True
    dependency_builder: Any = staticmethod(Depends)

    router_class: Any
    broker_wrapper: Any

    @pytest.mark.parametrize(
        ("by_alias", "key"),
        (
            pytest.param(True, "publicValue", id="alias"),
            pytest.param(False, "value", id="field"),
        ),
    )
    def test_reply_response_model(self, by_alias: bool, key: str) -> None:
        router = self.router_class()

        @router.subscriber(
            "requests",
            title="RPC",
            response_model=PublicResult,
            response_model_by_alias=by_alias,
        )
        async def handler(msg: str) -> dict[str, str]: ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        components = document["components"]
        assert components["messages"]["RPC:Reply:Message"]["payload"] == {
            "$ref": "#/components/schemas/PublicResult",
        }
        assert set(components["schemas"]["PublicResult"]["properties"]) == {key}

    def test_reply_response_model_collection(self) -> None:
        router = self.router_class()

        @router.subscriber("requests", title="RPC", response_model=list[PublicResult])
        async def handler(msg: str) -> Any: ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        schemas = document["components"]["schemas"]
        assert schemas["RPC:Reply:Message:Payload"]["items"] == {
            "$ref": "#/components/schemas/PublicResult",
        }
        assert "PublicResult" in schemas

    def test_reply_serialized_timestamps(self) -> None:
        router = self.router_class()

        @router.subscriber("inferred", title="Inferred")
        async def inferred(msg: str) -> EventTime: ...

        @router.subscriber(
            "explicit",
            title="Explicit",
            response_model=EventTime,
            response_model_by_alias=False,
        )
        async def explicit(msg: str) -> EventTime: ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        messages = document["components"]["messages"]
        for operation, field in (("Inferred", "eventTime"), ("Explicit", "timestamp")):
            payload = messages[f"{operation}:Reply:Message"]["payload"]
            schema = resolve_local_ref(document, payload["$ref"])
            assert schema["properties"][field]["type"] == "number"

    def test_reply_inferred_and_disabled_response_model(self) -> None:
        router = self.router_class()

        @router.subscriber("inferred", title="Inferred", response_model_by_alias=False)
        async def inferred(msg: str) -> PublicResult: ...

        @router.subscriber("unknown", title="Unknown", response_model=None)
        async def unknown(msg: str) -> PublicResult: ...

        @router.subscriber("empty", title="Empty")
        async def empty(msg: str) -> None: ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        messages = document["components"]["messages"]
        assert messages["Unknown:Reply:Message"]["payload"] == {}
        assert messages["Inferred:Reply:Message"]["payload"] == {
            "$ref": "#/components/schemas/PublicResult",
        }
        assert messages["Empty:Reply:Message"]["payload"] == {"type": "null"}
        assert set(document["components"]["schemas"]["PublicResult"]["properties"]) == {
            "publicValue"
        }

    def test_inferred_reply_uses_generic_encoder(self) -> None:
        router = self.router_class()

        @router.subscriber("requests", title="RPC")
        async def handler(msg: str) -> SerializedInt:
            return 42

        @router.subscriber("amount", title="Amount")
        async def amount(msg: str) -> Annotated[Decimal, Field(description="Price")]: ...

        doc = AsyncAPI(router.broker).to_specification().to_jsonable()
        assert (
            doc["components"]["schemas"]["RPC:Reply:Message:Payload"]["type"] == "integer"
        )
        schema = doc["components"]["schemas"]["Amount:Reply:Message:Payload"]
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
        self, annotation: Any, value: Any, inferred: Any, explicit: str, item_type: str
    ) -> None:
        router = self.router_class()

        @router.subscriber("inferred", title="Inferred")
        async def infer(msg: str) -> annotation:
            return [value]

        @router.subscriber("explicit", title="Explicit", response_model=annotation)
        async def model(msg: str) -> annotation:
            return [value]

        async with self.broker_wrapper(router.broker) as broker:
            for name, expected in (("inferred", inferred), ("explicit", explicit)):
                response = await broker.request("hello", name)
                assert await response.decode() == [expected]

        doc = AsyncAPI(router.broker).to_specification().to_jsonable()
        schemas = doc["components"]["schemas"]
        assert schemas["Inferred:Reply:Message:Payload"]["items"]["type"] == item_type
        assert schemas["Explicit:Reply:Message:Payload"]["items"]["type"] == "string"

    @pytest.mark.asyncio()
    async def test_reply_content_type(self) -> None:
        router = self.router_class()

        @router.subscriber("inferred", title="Inferred")
        async def inferred(msg: str) -> timedelta:
            return timedelta(seconds=12)

        @router.subscriber("explicit", title="Explicit", response_model=timedelta)
        async def explicit(msg: str) -> timedelta:
            return timedelta(seconds=12)

        doc = AsyncAPI(router.broker).to_specification().to_jsonable()
        async with self.broker_wrapper(router.broker) as broker:
            for name in ("Inferred", "Explicit"):
                response = await broker.request("hello", name.lower())
                message = doc["components"]["messages"][f"{name}:Reply:Message"]
                assert (
                    message.get("contentType", doc["defaultContentType"])
                    == response.content_type
                )

    def test_reply_on_router_broker(self) -> None:
        router = self.router_class()

        @router.broker.subscriber("requests", title="RPC")
        async def handler(msg: str) -> PublicResult: ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        assert document["components"]["messages"]["RPC:Reply:Message"]["payload"] == {
            "$ref": "#/components/schemas/PublicResult",
        }

    def test_reply_unresolved_annotation(self) -> None:
        router = self.router_class()

        @router.subscriber("requests", title="RPC")
        async def handler(msg: str) -> "Unavailable": ...

        document = AsyncAPI(router.broker).to_specification().to_jsonable()
        assert document["components"]["messages"]["RPC:Reply:Message"]["payload"] == {}

    def test_reply_preserves_annotation_metadata(self) -> None:
        router = self.router_class()

        @router.subscriber("requests", title="RPC")
        async def handler(
            msg: Annotated[str, "customer name"],
        ) -> Annotated[int, "customer number"]:
            return len(msg)

        @router.subscriber("forward", title="Forward")
        async def forward(msg: str) -> "PublicResult": ...

        doc = AsyncAPI(router.broker).to_specification().to_jsonable()
        assert (
            doc["components"]["schemas"]["RPC:Reply:Message:Payload"]["type"] == "integer"
        )
        assert doc["components"]["messages"]["Forward:Reply:Message"]["payload"] == {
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

        async with self.broker_wrapper(broker.broker):
            with TestClient(app) as client:
                response_json = client.get("/asyncapi_schema.json").json()

                assert response_json == {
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
