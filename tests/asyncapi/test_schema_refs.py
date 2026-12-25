from collections.abc import Callable
from copy import deepcopy
from importlib import import_module
from typing import Any, TypeAlias

import pytest
from dirty_equals import IsPartialDict
from fast_depends.library.schema_processing import process_schema

from faststream.specification.asyncapi.message import prepare_payload
from tests.asyncapi.base.serialization import assert_local_refs_resolve, resolve_local_ref

ComponentGenerator: TypeAlias = Callable[[dict[str, Any]], dict[str, Any]]


@pytest.fixture(
    params=(
        pytest.param("v2_6_0", id="asyncapi-2.6"),
        pytest.param("v3_0_0", id="asyncapi-3.0"),
    )
)
def component_payload(request: pytest.FixtureRequest) -> ComponentGenerator:

    module = import_module(f"faststream.specification.asyncapi.{request.param}.generate")

    schemas: dict[str, Any] = {}
    messages: dict[str, Any] = {}

    def generate(native: dict[str, Any]) -> dict[str, Any]:
        message = module.Message(
            title="Message", payload=prepare_payload(native, prefix="Case")
        )
        kwargs: dict[str, Any] = {
            "m": message,
            "channel_name": "Channel",
            "payloads": schemas,
            "messages": messages,
        }
        if request.param == "v3_0_0":
            kwargs["message_name"] = "Message"
        module._resolve_msg_payloads(**kwargs)
        return {
            "components": {
                "schemas": schemas,
                "messages": {"Message": {"payload": message.payload}},
            }
        }

    return generate


class TestSchemaReferences:
    def test_colliding_bundles_keep_internal_references(
        self, component_payload: ComponentGenerator
    ) -> None:
        """https://github.com/ag2ai/faststream/pull/3334#pullrequestreview-6020282539."""
        documents = [
            component_payload({
                "title": title,
                "type": "array",
                "items": {"$ref": "#/$defs/Container"},
                "$defs": {
                    "Container": {
                        "properties": {"record": {"$ref": "#/$defs/Record"}},
                    },
                    "Record": {
                        "properties": {
                            "value": {"type": field_type},
                            "child": {"$ref": "#/$defs/Record"},
                        },
                    },
                },
            })
            for title, field_type in (("First", "integer"), ("Second", "string"))
        ]
        document = documents[-1]
        schemas = document["components"]["schemas"]
        records = [
            resolve_local_ref(document, schemas[title]["items"]["$ref"])["properties"][
                "record"
            ]["$ref"]
            for title in ("First", "Second")
        ]
        assert [resolve_local_ref(document, reference) for reference in records] == [
            {"properties": {"value": {"type": "integer"}, "child": {"$ref": records[0]}}},
            {"properties": {"value": {"type": "string"}, "child": {"$ref": records[1]}}},
        ]
        assert_local_refs_resolve(document)

    def test_overloaded_payloads_keep_separate_definitions(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "oneOf": {
                f"{name}:Payload": prepare_payload(
                    process_schema(
                        {
                            "type": "object",
                            "additionalProperties": {"type": field_type},
                            "properties": {
                                "value": {
                                    "type": field_type,
                                    "allOf": [{"$ref": "#/additionalProperties"}],
                                }
                            },
                        },
                        embed=True,
                    ),
                    prefix=name,
                )
                for name, field_type in (("First", "integer"), ("Second", "string"))
            },
        }
        document = component_payload(native)
        schemas = document["components"]["schemas"]
        selected = [schemas[f"{name}:Payload"] for name in ("First", "Second")]
        selected = [
            resolve_local_ref(document, value["$ref"]) if "$ref" in value else value
            for value in selected
        ]
        assert [
            (
                value["type"],
                resolve_local_ref(document, value["allOf"][0]["$ref"])["type"],
            )
            for value in selected
        ] == [("integer", "integer"), ("string", "string")]
        assert_local_refs_resolve(document)

    def test_root_pointer_ref_is_rebased(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "title": "Payload",
            "type": "object",
            "properties": {
                "actual": {"type": "string"},
                "copy": {"$ref": "#/properties/actual"},
            },
        }
        document = component_payload(native)
        assert document["components"]["schemas"]["Payload"]["properties"]["copy"] == {
            "$ref": "#/components/schemas/Payload/properties/actual"
        }
        assert_local_refs_resolve(document)

    def test_repeated_payload_title_keeps_each_reference(
        self, component_payload: ComponentGenerator
    ) -> None:
        types = ["integer", "string", "boolean"]
        documents = [component_payload({"title": "Shared", "type": t}) for t in types]
        refs = [
            d["components"]["messages"]["Message"]["payload"]["$ref"] for d in documents
        ]
        assert [resolve_local_ref(documents[-1], ref)["type"] for ref in refs] == types

    def test_colliding_overloaded_payload_rebases_its_own_root_ref(
        self, component_payload: ComponentGenerator
    ) -> None:
        component_payload({"title": "Shared", "type": "integer"})
        document = component_payload({
            "oneOf": {
                "Shared": {
                    "title": "Shared",
                    "properties": {
                        "actual": {"type": "string"},
                        "copy": {"$ref": "#/properties/actual"},
                    },
                },
                "Other": {"title": "Other", "type": "null"},
            }
        })
        components = document["components"]
        assert components["schemas"]["Shared"] == {"title": "Shared", "type": "integer"}
        reference = components["messages"]["Message"]["payload"]["oneOf"][0]["$ref"]
        schema = resolve_local_ref(document, reference)
        assert schema["title"] == "Shared"
        assert schema["properties"]["copy"] == {"$ref": f"{reference}/properties/actual"}
        assert_local_refs_resolve(document)

    def test_schema_dependencies_refs_are_rebased(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "title": "Payload",
            "type": "object",
            "dependencies": {
                "name": {"properties": {"alias": {"$ref": "#/definitions/Value"}}}
            },
            "definitions": {"Value": {"type": "string"}},
        }
        document = component_payload(native)
        assert document["components"]["schemas"]["Payload"]["dependencies"]["name"][
            "properties"
        ]["alias"] == {"$ref": "#/components/schemas/Value"}
        assert_local_refs_resolve(document)

    def test_scoped_resource_keeps_recursive_definitions(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "$id": "https://example.test/payload",
            "$ref": "#/$defs/Node",
            "$defs": {
                "Node": {
                    "title": "Node",
                    "type": "object",
                    "properties": {"child": {"$ref": "#/$defs/Node"}},
                }
            },
        }
        schema = component_payload(native)["components"]["schemas"]["Case:Payload"]
        assert schema == {**native, "title": "Case:Payload"}

    def test_root_ref_keeps_all_sibling_constraints(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "$ref": "#/$defs/Actual",
            "allOf": [{"minLength": 3}],
            "$defs": {"Actual": {"type": "string"}},
        }
        schema = component_payload(native)["components"]["schemas"]["Case:Payload"]
        assert schema["allOf"] == [{"type": "string"}, {"minLength": 3}]

    def test_conflicting_definition_names_fail_clearly(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "title": "Payload",
            "properties": {
                "text": {"$ref": "#/$defs/Shared"},
                "count": {"$ref": "#/definitions/Shared"},
            },
            "$defs": {"Shared": {"type": "string"}},
            "definitions": {"Shared": {"type": "integer"}},
        }
        with pytest.raises(
            ValueError, match="Conflicting schema definitions for 'Shared'"
        ):
            component_payload(native)

    def test_reference_tail_preserves_literal_percent_encoding(
        self, component_payload: ComponentGenerator
    ) -> None:
        native = {
            "title": "Payload",
            "type": "object",
            "properties": {"value": {"$ref": "#/$defs/Container/properties/%252F"}},
            "$defs": {
                "Container": {"type": "object", "properties": {"%2F": {"type": "string"}}}
            },
        }
        document = component_payload(native)
        assert document["components"]["schemas"]["Payload"]["properties"]["value"] == {
            "$ref": "#/components/schemas/Container/properties/%252F"
        }
        assert_local_refs_resolve(document)

    def test_shared_schema_nodes_are_rewritten_once(
        self, component_payload: ComponentGenerator
    ) -> None:
        shared = {"$ref": "#/$defs/Leaf"}
        native = {
            "title": "Payload",
            "type": "object",
            "properties": {"first": shared, "second": shared},
            "$defs": {"Leaf": {"type": "string"}},
        }
        original = deepcopy(native)
        document = component_payload(native)
        schema = document["components"]["schemas"]["Payload"]
        assert schema["properties"] == {
            "first": {"$ref": "#/components/schemas/Leaf"},
            "second": {"$ref": "#/components/schemas/Leaf"},
        }
        assert native == original
        assert_local_refs_resolve(document)

    def test_shared_nodes_preserve_resource_scope_and_data_literals(
        self, component_payload: ComponentGenerator
    ) -> None:
        shared = {"$ref": "#/$defs/Leaf"}
        resource = {
            "$id": "https://example.test/local",
            "type": "object",
            "properties": {"local": shared},
            "$defs": {"Leaf": {"type": "integer"}},
        }
        native = {
            "title": "Payload",
            "type": "object",
            "properties": {"global": shared, "scoped": resource},
            "default": shared,
            "examples": [shared],
            "$defs": {"Leaf": {"type": "string"}},
        }
        original = deepcopy(native)
        document = component_payload(native)
        schema = document["components"]["schemas"]["Payload"]
        assert schema == IsPartialDict({
            "properties": {
                "global": {"$ref": "#/components/schemas/Leaf"},
                "scoped": resource,
            },
            "default": {"$ref": "#/$defs/Leaf"},
            "examples": [{"$ref": "#/$defs/Leaf"}],
        })
        assert native == original
        assert_local_refs_resolve(document)
