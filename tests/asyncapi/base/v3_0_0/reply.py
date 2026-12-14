from typing import TYPE_CHECKING, Annotated, Any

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
)
from tests.marks import pydantic_v2

from .basic import AsyncAPI300Factory

if TYPE_CHECKING:
    from tests.asyncapi.base.serialization import Opaque as Unavailable


class In(pydantic.BaseModel):
    value: int


class Out(pydantic.BaseModel):
    result: str


class ReplyTestcase(AsyncAPI300Factory):
    broker_class: Any
    reply_header = False

    @pytest.mark.parametrize(
        "annotation",
        (
            pytest.param(Item, id="struct"),
            pytest.param(list[Item], id="collection"),
            pytest.param(Tree, id="recursive"),
        ),
    )
    def test_msgspec_reply(self, annotation: Any) -> None:
        broker = self.broker_class(serializer=MsgSpecSerializer())

        @broker.subscriber("requests", title="RPC")
        async def handler() -> annotation: ...

        doc = self.get_spec(broker).to_jsonable()
        assert_msgspec_payload(doc, annotation)
        name = "Tree" if annotation is Tree else "Item"
        payload = doc["components"]["messages"]["RPC:Reply:Message"]["payload"]
        if annotation == list[Item]:
            assert payload == {"$ref": "#/components/schemas/RPC:Reply:Message:Payload"}
        else:
            assert payload == {"$ref": f"#/components/schemas/{name}"}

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

    @pytest.mark.parametrize(
        "disabled",
        (pytest.param(False, id="automatic"), pytest.param(True, id="no-reply")),
    )
    def test_reply_independent_of_publishers(self, disabled: bool) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC", no_reply=disabled)
        @broker.publisher("events", title="Events")
        @broker.publisher("audit", title="Audit")
        async def handler(request: In) -> Out: ...

        doc = self.get_spec(broker).to_jsonable()
        operations = doc["operations"]
        assert set(operations) == {"RPC", "Events", "Audit"}
        assert all("reply" not in operations[name] for name in ("Events", "Audit"))
        if disabled:
            assert "reply" not in operations["RPC"]
            assert set(doc["channels"]) == set(operations)
            assert set(doc["components"]["messages"]) == {
                "RPC:SubscribeMessage",
                "Events:Message",
                "Audit:Message",
            }
        else:
            assert operations["RPC"]["reply"]["channel"] == {
                "$ref": "#/channels/RPC:Reply"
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

        @broker.subscriber("skipped", title="Skipped")
        async def skipped() -> SkipJsonSchema[int]: ...

        doc = self.get_spec(broker).to_jsonable()
        messages = doc["components"]["messages"]
        assert messages["Empty:Reply:Message"]["payload"] == {"type": "null"}
        assert messages["Unknown:Reply:Message"]["payload"] == {}
        assert messages["Wrapped:Reply:Message"]["payload"] == {}
        assert messages["Mixed:Reply:Message"]["payload"] == {}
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

    def test_reply_unresolved_annotation(self) -> None:
        broker = self.broker_class(apply_types=False)

        @broker.subscriber("requests", title="RPC")
        async def handler(msg: str) -> "Unavailable": ...

        doc = self.get_spec(broker).to_jsonable()
        assert doc["components"]["messages"]["RPC:Reply:Message"]["payload"] == {}

    def test_reply_uses_generic_encoder(self) -> None:
        broker = self.broker_class()

        @broker.subscriber("requests", title="RPC")
        async def handler() -> Annotated[
            int, pydantic.PlainSerializer(str, return_type=str)
        ]:
            return 42

        doc = self.get_spec(broker).to_jsonable()
        assert (
            doc["components"]["schemas"]["RPC:Reply:Message:Payload"]["type"] == "integer"
        )

    def test_msgspec_reply_schema_hook_error(self) -> None:
        def hook(annotation: type) -> dict[str, Any]:
            msg = "schema_hook failed"
            raise TypeError(msg)

        broker = self.broker_class(serializer=MsgSpecSerializer(schema_hook=hook))

        @broker.subscriber("requests", title="RPC")
        async def handler() -> Opaque: ...

        # Even an unsupported response must leave the 2.6 export untouched.
        AsyncAPI(broker, schema_version="2.6.0").to_specification()
        with pytest.raises(TypeError, match="schema_hook failed"):
            self.get_spec(broker)

    def test_opaque_msgspec_reply(self) -> None:
        broker = self.broker_class(serializer=MsgSpecSerializer())

        @broker.subscriber("requests", title="RPC")
        async def handler() -> Opaque: ...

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
        for key in ("Node", "Node:Reply"):
            assert schemas[key]["properties"]["children"]["items"] == {
                "$ref": f"#/components/schemas/{key}",
            }
