from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Literal

import pydantic
import pytest
from fast_depends.msgspec import MsgSpecSerializer
from pydantic.json_schema import SkipJsonSchema

from faststream import Response
from faststream.specification import AsyncAPI
from tests.asyncapi.base.serialization import (
    Item,
    Opaque,
    Tree,
    assert_local_refs_resolve,
    assert_msgspec_payload,
    resolve_local_ref,
)
from tests.marks import pydantic_v2

from .basic import AsyncAPI300Factory

if TYPE_CHECKING:
    from tests.asyncapi.base.serialization import Opaque as Unavailable


class In(pydantic.BaseModel):
    value: int


class Out(pydantic.BaseModel):
    result: str


SerializedInt = Annotated[int, pydantic.PlainSerializer(str, return_type=str)]


def _failing_schema_hook(annotation: type) -> dict[str, Any]:
    msg = "schema_hook failed"
    raise TypeError(msg)


class ReplyTestcase(AsyncAPI300Factory):
    broker_class: Any
    reply_header = False

    @pytest.mark.parametrize(
        ("annotation", "name"),
        (
            pytest.param(Item, Item.__name__, id="struct"),
            pytest.param(list[Item], Item.__name__, id="collection"),
            pytest.param(Tree, Tree.__name__, id="recursive"),
        ),
    )
    def test_msgspec_reply(self, annotation: Any, name: str) -> None:
        broker = self.broker_class(serializer=MsgSpecSerializer())

        @broker.subscriber("requests", title="RPC")
        async def handler() -> annotation: ...

        doc = self.get_spec(broker).to_jsonable()
        assert_msgspec_payload(doc, annotation)
        payload = doc["components"]["messages"]["RPC:Reply:Message"]["payload"]
        if annotation == list[Item]:
            assert payload == {"$ref": "#/components/schemas/RPC:Reply:Message:Payload"}
        else:
            assert payload == {"$ref": f"#/components/schemas/{name}"}

    def test_msgspec_mixed_literal_reply(self) -> None:
        broker = self.broker_class(serializer=MsgSpecSerializer())

        @broker.subscriber("requests", title="RPC")
        async def handler() -> Literal["pending", 42]: ...

        doc = self.get_spec(broker).to_jsonable()
        payload = doc["components"]["messages"]["RPC:Reply:Message"]["payload"]
        assert set(resolve_local_ref(doc, payload["$ref"])["enum"]) == {"pending", 42}

    def test_rpc_reply(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/1586."""
        broker = self.broker_class()

        @broker.subscriber("RPC", title="RPC")
        async def handler(request: In) -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        expected = {
            "channel": {"$ref": "#/channels/RPC:Reply"},
            "messages": [{"$ref": "#/channels/RPC:Reply/messages/Message"}],
        }
        if self.reply_header:
            expected["address"] = {"location": "$message.header#/reply_to"}
        assert doc["operations"]["RPC"]["reply"] == expected
        assert doc["channels"]["RPC:Reply"] == {
            "servers": doc["channels"]["RPC"]["servers"],
            "messages": {"Message": {"$ref": "#/components/messages/RPC:Reply:Message"}},
        }
        messages = doc["components"]["messages"]
        assert messages["RPC:SubscribeMessage"]["payload"] == {
            "$ref": "#/components/schemas/In"
        }
        assert messages["RPC:Reply:Message"]["payload"] == {
            "$ref": "#/components/schemas/Out"
        }
        assert doc["components"]["schemas"]["Out"]["properties"] == {
            "result": {"title": "Result", "type": "string"},
        }

    def test_reply_address_description(self) -> None:
        broker = self.broker_class()

        @broker.subscriber(
            "requests",
            title="RPC",
            description="Order requests",
            reply_address_description="Order updates for the caller",
        )
        async def handler(request: In) -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["channels"]["RPC"]["description"] == "Order requests"
        reply_channel = doc["channels"]["RPC:Reply"]
        reply = doc["operations"]["RPC"]["reply"]
        if self.reply_header:
            assert "description" not in reply_channel
            assert reply["address"] == {
                "location": "$message.header#/reply_to",
                "description": "Order updates for the caller",
            }
        else:
            assert "address" not in reply
            assert reply_channel["description"] == "Order updates for the caller"

    def test_reply_independent_of_publishers(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        @broker.publisher("events", title="Events")
        @broker.publisher("audit", title="Audit")
        async def handler(request: In) -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        operations = doc["operations"]
        assert set(operations) == {"RPC", "Events", "Audit"}
        assert all("reply" not in operations[name] for name in ("Events", "Audit"))
        reply = operations["RPC"]["reply"]
        assert reply["channel"] == {"$ref": "#/channels/RPC:Reply"}
        assert reply["messages"] == [{"$ref": "#/channels/RPC:Reply/messages/Message"}]

    def test_no_reply_with_publishers(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC", no_reply=True)
        @broker.publisher("events", title="Events")
        @broker.publisher("audit", title="Audit")
        async def handler(request: In) -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        operations = doc["operations"]
        assert set(operations) == {"RPC", "Events", "Audit"}
        assert all("reply" not in operation for operation in operations.values())
        assert set(doc["channels"]) == set(operations)
        assert set(doc["components"]["messages"]) == {
            "RPC:SubscribeMessage",
            "Events:Message",
            "Audit:Message",
        }

    def test_empty_and_unknown_reply(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("empty", title="Empty")
        async def empty() -> None: ...

        @broker.subscriber("unknown", title="Unknown")
        async def untyped(): ...  # type: ignore[no-untyped-def]

        @broker.subscriber("wrapped", title="Wrapped")
        async def wrapped() -> Response: ...

        @broker.subscriber("mixed", title="Mixed")
        async def mixed() -> int | Response: ...

        @broker.subscriber("annotated", title="Annotated")
        async def annotated() -> Annotated[
            Response | str, pydantic.Field(description="value")
        ]: ...

        @broker.subscriber("member", title="Member")
        async def member() -> (
            Annotated[Response, pydantic.Field(description="value")] | str
        ): ...

        @broker.subscriber("skipped", title="Skipped")
        async def skipped() -> SkipJsonSchema[int]: ...

        doc = self.get_spec(broker).to_jsonable()
        messages = doc["components"]["messages"]
        assert messages["Empty:Reply:Message"]["payload"] == {"type": "null"}
        assert messages["Unknown:Reply:Message"]["payload"] == {}
        assert messages["Wrapped:Reply:Message"]["payload"] == {}
        assert messages["Mixed:Reply:Message"]["payload"] == {}
        assert messages["Annotated:Reply:Message"]["payload"] == {}
        assert messages["Member:Reply:Message"]["payload"] == {}
        assert messages["Skipped:Reply:Message"]["payload"] == {}

    def test_filtered_reply(self) -> None:
        broker = self.broker_class()
        sub = broker.subscriber("requests", title="RPC")

        @sub(filter=lambda _: True)
        async def first(value: int) -> list[Out]: ...

        @sub(filter=lambda _: True)
        async def second(value: str) -> list[Out]: ...

        @sub(filter=lambda _: True)
        async def third(value: float) -> list[str]: ...

        @sub
        async def other(value: bytes) -> Any: ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["components"]["messages"]["RPC:Reply:Message"]["payload"] == {
            "anyOf": [
                {"$ref": "#/components/schemas/RPC:Reply:Message:Payload"},
                {"$ref": "#/components/schemas/RPC:Reply:Message:Payload:Reply"},
                {},
            ],
        }
        assert doc["components"]["schemas"]["RPC:Reply:Message:Payload"]["items"] == {
            "$ref": "#/components/schemas/Out"
        }
        assert "Out" in doc["components"]["schemas"]
        assert doc["components"]["schemas"]["RPC:Reply:Message:Payload:Reply"][
            "items"
        ] == {
            "type": "string",
        }
        assert_local_refs_resolve(doc)
        assert self.get_spec(broker).to_jsonable() == doc

    def test_filtered_reply_distinguishes_boolean_and_number(self) -> None:
        broker = self.broker_class()
        sub = broker.subscriber("requests", title="RPC")

        @sub(filter=lambda _: True)
        async def boolean() -> Annotated[
            Any, pydantic.Field(json_schema_extra={"const": True})
        ]: ...

        @sub
        async def number() -> Annotated[
            Any, pydantic.Field(json_schema_extra={"const": 1})
        ]: ...

        doc = self.get_spec(broker).to_jsonable()
        payload = doc["components"]["messages"]["RPC:Reply:Message"]["payload"]
        values = [
            resolve_local_ref(doc, item["$ref"])["const"] for item in payload["anyOf"]
        ]
        assert [(type(value), value) for value in values] == [(bool, True), (int, 1)]

    def test_reply_content_type(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("text", title="Text")
        async def text() -> str: ...

        @broker.subscriber("optional", title="Optional")
        async def optional() -> str | None: ...

        @broker.subscriber("status", title="Status")
        async def status() -> Annotated[Literal["pending", "done"], pydantic.Field()]: ...

        @broker.subscriber("amount", title="Amount")
        async def amount() -> Decimal: ...

        @broker.subscriber("binary", title="Binary")
        async def binary() -> bytes: ...

        sub = broker.subscriber("mixed", title="Mixed")

        @sub(filter=lambda _: True)
        async def first() -> str: ...

        @sub
        async def second() -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        messages = doc["components"]["messages"]
        assert messages["Text:Reply:Message"]["contentType"] == "text/plain"
        assert messages["Status:Reply:Message"]["contentType"] == "text/plain"
        assert doc["defaultContentType"] == "application/json"
        assert messages["Optional:Reply:Message"]["contentType"] == "text/plain"
        assert (
            messages["Binary:Reply:Message"]["contentType"] == "application/octet-stream"
        )
        assert "contentType" not in messages["Amount:Reply:Message"]

        reply = doc["operations"]["Mixed"]["reply"]
        text_ref, json_ref = reply["messages"]
        text_link = resolve_local_ref(doc, text_ref["$ref"])
        json_link = resolve_local_ref(doc, json_ref["$ref"])
        text_message = resolve_local_ref(doc, text_link["$ref"])
        json_message = resolve_local_ref(doc, json_link["$ref"])
        assert text_message["contentType"] == "text/plain"
        assert resolve_local_ref(doc, text_message["payload"]["$ref"])["type"] == "string"
        assert "contentType" not in json_message
        assert json_message["payload"] == {"$ref": "#/components/schemas/Out"}
        assert_local_refs_resolve(doc)

    def test_msgspec_binary_reply(self) -> None:
        broker = self.broker_class(serializer=MsgSpecSerializer())

        @broker.subscriber("requests", title="RPC")
        async def handler() -> bytes: ...

        doc = self.get_spec(broker).to_jsonable()
        message = doc["components"]["messages"]["RPC:Reply:Message"]
        assert message["contentType"] == "application/octet-stream"
        payload = resolve_local_ref(doc, message["payload"]["$ref"])
        assert payload["format"] == "binary"
        assert "contentEncoding" not in payload

    def test_reply_unresolved_annotation(self) -> None:
        broker = self.broker_class(apply_types=False)

        @broker.subscriber("requests", title="RPC")
        async def handler(msg: str) -> "Unavailable": ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["components"]["messages"]["RPC:Reply:Message"]["payload"] == {}

    def test_reply_uses_generic_encoder(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        async def handler() -> SerializedInt:
            return 42

        @broker.subscriber("nested", title="Nested")
        async def nested() -> list[dict[str, SerializedInt | None]]: ...

        doc = self.get_spec(broker).to_jsonable()
        schemas = doc["components"]["schemas"]
        assert schemas["RPC:Reply:Message:Payload"]["type"] == "integer"
        items = schemas["Nested:Reply:Message:Payload"]["items"]
        assert items["additionalProperties"]["anyOf"] == [
            {"type": "integer"},
            {"type": "null"},
        ]

    def test_msgspec_reply_schema_hook_error(self) -> None:
        broker = self.broker_class(
            serializer=MsgSpecSerializer(schema_hook=_failing_schema_hook)
        )

        @broker.subscriber("requests", title="RPC")
        async def handler() -> Opaque: ...

        # Even an unsupported response must leave the 2.6 export untouched.
        AsyncAPI(broker, schema_version="2.6.0").to_specification()
        with pytest.raises(TypeError, match="schema_hook failed"):
            self.get_spec(broker)

    def test_msgspec_no_reply_skips_schema_hook(self) -> None:
        broker = self.broker_class(
            serializer=MsgSpecSerializer(schema_hook=_failing_schema_hook)
        )

        @broker.subscriber("requests", title="RPC", no_reply=True)
        async def handler() -> Opaque: ...

        AsyncAPI(broker, schema_version="2.6.0").to_specification()
        doc = self.get_spec(broker).to_jsonable()
        assert "reply" not in doc["operations"]["RPC"]

    @pytest.mark.parametrize(
        ("annotation", "apply_types"),
        (
            pytest.param(Opaque, True, id="opaque"),
            pytest.param(list[int] | list[str], False, id="array-union"),
            pytest.param(Response | int, False, id="response-union"),
            pytest.param("Unavailable", False, id="unresolved"),
        ),
    )
    def test_unsupported_msgspec_reply(self, annotation: Any, apply_types: bool) -> None:
        broker = self.broker_class(
            serializer=MsgSpecSerializer(), apply_types=apply_types
        )

        @broker.subscriber("requests", title="RPC")
        async def handler() -> annotation: ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["components"]["messages"]["RPC:Reply:Message"]["payload"] == {}

    def test_reply_name_collision(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("first", title="RPC")
        async def first() -> int: ...

        @broker.subscriber("second", title="RPC:Reply", no_reply=True)
        async def second() -> None: ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["channels"]["RPC:Reply"]["address"] == "second"
        assert doc["operations"]["RPC"]["reply"]["channel"] == {
            "$ref": "#/channels/RPC:Reply:2"
        }
        assert doc["operations"]["RPC"]["reply"]["messages"] == [
            {"$ref": "#/channels/RPC:Reply:2/messages/Message"}
        ]
        assert_local_refs_resolve(doc)

    def test_reply_escaped_title(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="A/B~ C")
        async def subscriber() -> str: ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["operations"]["A/B~ C"]["reply"]["messages"] == [
            {"$ref": "#/channels/A.B~0%20C:Reply/messages/Message"},
        ]
        assert doc["channels"]["A.B~ C:Reply"]["messages"]["Message"] == {
            "$ref": "#/components/messages/A.B~0%20C:Reply:Message",
        }

    @pydantic_v2
    def test_reply_serialization_schema(self) -> None:
        class Model(pydantic.BaseModel):
            value: int = pydantic.Field(
                validation_alias="inputKey", serialization_alias="outputKey"
            )

            @pydantic.computed_field
            def twice(self) -> int:
                return self.value * 2

        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        async def handler(body: Model) -> Model: ...

        doc = self.get_spec(broker).to_jsonable()
        schemas = doc["components"]["schemas"]
        assert set(schemas["Model"]["properties"]) == {"inputKey"}
        payload = doc["components"]["messages"]["RPC:Reply:Message"]["payload"]
        assert payload == {"$ref": "#/components/schemas/Model:Reply"}
        assert set(schemas["Model:Reply"]["properties"]) == {"outputKey", "twice"}

    def test_reply_omitted_in_v2(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        async def handler(body: In) -> Out: ...

        doc = AsyncAPI(broker, schema_version="2.6.0").to_specification().to_jsonable()
        assert set(doc["channels"]) == {"RPC"}
        assert set(doc["components"]["schemas"]) == {"In"}

    def test_recursive_reply_with_output_alias(self) -> None:
        class Node(pydantic.BaseModel):
            value: int = pydantic.Field(serialization_alias="encoded")
            children: list["Node"]

        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        async def handler(body: Node) -> Node: ...

        schemas = self.get_spec(broker).to_jsonable()["components"]["schemas"]
        assert schemas["Node"]["properties"]["children"]["items"] == {
            "$ref": "#/components/schemas/Node",
        }
        assert schemas["Node:Reply"]["properties"]["children"]["items"] == {
            "$ref": "#/components/schemas/Node:Reply",
        }
