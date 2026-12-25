from collections.abc import Callable
from copy import deepcopy
from itertools import starmap
from typing import Any, cast
from urllib.parse import quote, unquote


def to_camelcase(*names: str) -> str:
    return " ".join(names).replace("_", " ").title().replace(" ", "")


def resolve_payloads(
    payloads: list[tuple["dict[str, Any]", str]],
    extra: str = "",
    served_words: int = 1,
) -> "dict[str, Any]":
    ln = len(payloads)
    payload: dict[str, Any]
    if ln > 1:
        one_of_payloads = {}

        for body, handler_name in payloads:
            title = body["title"]
            words = title.split(":")

            if len(words) > 1:  # not pydantic model case
                body["title"] = title = ":".join(
                    filter(
                        bool,
                        (
                            handler_name,
                            extra if extra not in words else "",
                            *words[served_words:],
                        ),
                    ),
                )

            one_of_payloads[title] = body

        payload = {"oneOf": one_of_payloads}

    elif ln == 1:
        payload = payloads[0][0]

    else:
        payload = {}

    return payload


def clear_key(key: str) -> str:
    return key.replace("/", ".")


def ref(*parts: str) -> dict[str, str]:
    return {"$ref": "#/" + "/".join(_encode_json_pointer_part(p) for p in parts)}


def _encode_json_pointer_part(part: str) -> str:
    pointer_part = part.replace("~", "~0").replace("/", "~1")
    return quote(pointer_part, safe="~:._-")


_SCHEMA_MAPS = frozenset({
    "properties",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
    "$defs",
    "definitions",
})
_SCHEMA_LISTS = frozenset({"allOf", "anyOf", "oneOf", "prefixItems"})
_SCHEMA_VALUES = frozenset({
    "additionalProperties",
    "additionalItems",
    "unevaluatedProperties",
    "unevaluatedItems",
    "propertyNames",
    "items",
    "contains",
    "not",
    "if",
    "then",
    "else",
    "contentSchema",
})


def _rewrite_schema_ref(value: str, root_ref: str, names: dict[str, str]) -> str:
    for key in ("$defs", "definitions"):
        prefix = f"#/{key}/"
        if value.startswith(prefix):
            name, *tail = unquote(value[len(prefix) :]).split("/")
            name = name.replace("~1", "/").replace("~0", "~")
            target = ref("components", "schemas", clear_key(names.get(name, name)))[
                "$ref"
            ]
            return target + ("/" + quote("/".join(tail), safe="/~:._-") if tail else "")
    if value == "#" or value.startswith("#/"):
        return root_ref + value[1:]
    return value


def register_message_payload(
    payload: dict[str, Any],
    *,
    namespace: str,
    default_name: str,
    components: dict[str, Any],
) -> dict[str, Any]:
    one_of = payload.get("oneOf")
    if isinstance(one_of, dict) and one_of:
        return {
            **payload,
            "oneOf": [
                register_payload(
                    child,
                    name=name,
                    namespace=f"{namespace}:{name}",
                    components=components,
                )
                for name, child in one_of.items()
            ],
        }
    return register_payload(
        payload,
        name=payload.get("title", default_name),
        namespace=namespace,
        components=components,
    )


def register_payload(
    payload: dict[str, Any],
    *,
    name: str,
    namespace: str,
    components: dict[str, Any],
    fallback_name: str | None = None,
) -> dict[str, str]:
    key = clear_key(name)
    index = 0
    while True:
        # A recursive schema must reference its final component name.
        schema = _move_schema_refs(payload, name, key, namespace, components)
        definitions = _pop_schema_definitions(schema)
        if key not in components or _schemas_equal(components[key], schema):
            break
        index += 1
        prefix = clear_key(fallback_name or f"{namespace}:{name}")
        key = prefix if index == 1 else f"{prefix}:{index}"

    components.update(definitions)
    components[key] = schema
    return ref("components", "schemas", key)


def _schemas_equal(first: Any, second: Any) -> bool:
    # Python equality treats booleans and numbers as interchangeable.
    if type(first) is not type(second):
        return False
    if isinstance(first, dict):
        return first.keys() == second.keys() and all(
            _schemas_equal(value, second[name]) for name, value in first.items()
        )
    if isinstance(first, (list, tuple)):
        return len(first) == len(second) and all(
            starmap(_schemas_equal, zip(first, second, strict=True))
        )
    return bool(first == second)


def _move_schema_refs(
    original: dict[str, Any],
    name: str,
    component_key: str,
    namespace: str,
    components: dict[str, Any],
) -> dict[str, Any]:
    """Move local definitions to AsyncAPI components without changing data literals."""
    data = deepcopy(original)
    if "$id" in data:
        return data

    root_ref = ref("components", "schemas", component_key)["$ref"]

    def visit(schema: Any, names: dict[str, str]) -> Any:
        if not isinstance(schema, dict) or "$id" in schema:
            return schema
        schema = schema.copy()
        for key in ("$ref", "$dynamicRef", "$recursiveRef"):
            if isinstance(value := schema.get(key), str):
                schema[key] = _rewrite_schema_ref(value, root_ref, names)
        discriminator = schema.get("discriminator")
        if isinstance(discriminator, dict):
            _convert_discriminator(
                schema,
                discriminator,
                lambda value: _rewrite_schema_ref(value, root_ref, names),
            )
        for key, value in schema.items():
            if key in _SCHEMA_MAPS and isinstance(value, dict):
                schema[key] = {name: visit(child, names) for name, child in value.items()}
            elif (key in _SCHEMA_LISTS or key == "items") and isinstance(value, list):
                schema[key] = [visit(child, names) for child in value]
            elif key in _SCHEMA_VALUES:
                schema[key] = visit(value, names)
        return schema

    definitions = {
        name: child
        for definitions_key in ("$defs", "definitions")
        for name, child in data.get(definitions_key, {}).items()
    }
    names = {name: component_key}
    local_names = {
        name: f"{namespace}:{name}" if "$ref" in data else name for name in definitions
    }
    index = 0
    while definitions:
        current_names = {**names, **local_names}
        candidates = {name: clear_key(local_names[name]) for name in definitions}
        if not any(
            candidate == component_key
            or (
                candidate in components
                and not _schemas_equal(
                    components[candidate], visit(definitions[name], current_names)
                )
            )
            for name, candidate in candidates.items()
        ):
            break
        # Rename the whole bundle so dependent definitions stay together.
        index += 1
        prefix = namespace if index == 1 else f"{namespace}:{index}"
        local_names = {name: f"{prefix}:{name}" for name in definitions}

    for definitions_key in ("$defs", "definitions"):
        if definitions_key in data:
            data[definitions_key] = {
                local_names[name]: child for name, child in data[definitions_key].items()
            }
    return cast("dict[str, Any]", visit(data, {**names, **local_names}))


def _convert_discriminator(
    schema: dict[str, Any],
    original: dict[str, Any],
    rewrite: Callable[[str], str],
) -> None:
    discriminator = original.copy()
    schema["discriminator"] = discriminator
    if isinstance(mapping := discriminator.get("mapping"), dict):
        discriminator["mapping"] = {
            key: rewrite(value) if isinstance(value, str) else value
            for key, value in mapping.items()
        }
    if "propertyName" in discriminator:
        name = discriminator["propertyName"]
        schema["discriminator"] = name
        schema["properties"] = {name: {}, **schema.get("properties", {})}
        required = schema.get("required", [])
        if name not in required:
            schema["required"] = [*required, name]


def _pop_schema_definitions(payload: dict[str, Any]) -> dict[str, Any]:
    if "$id" in payload:
        return {}
    definitions: dict[str, Any] = {}
    for key in ("$defs", "definitions"):
        for name, schema in (payload.pop(key, None) or {}).items():
            normalized_name = clear_key(name)
            if normalized_name in definitions and not _schemas_equal(
                definitions[normalized_name], schema
            ):
                msg = f"Conflicting schema definitions for {normalized_name!r}."
                raise ValueError(msg)
            definitions[normalized_name] = schema
    return definitions
