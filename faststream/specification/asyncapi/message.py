from collections import deque
from collections.abc import Mapping, Sequence
from copy import deepcopy
from inspect import Parameter
from types import UnionType
from typing import TYPE_CHECKING, Annotated, Any, Literal, Union, get_args, get_origin
from urllib.parse import unquote

from fast_depends.core import CallModel
from fast_depends.library.schema_processing import process_schema
from fast_depends.library.serializer import OptionItem
from fast_depends.pydantic import PydanticSerializer
from pydantic import PlainSerializer, WrapSerializer
from pydantic.errors import (
    PydanticInvalidForJsonSchema,
    PydanticSchemaGenerationError,
    PydanticUserError,
)
from pydantic_core import PydanticOmit

from faststream._internal.constants import ContentTypes
from faststream._internal.di.body import BodyBinding
from faststream.exceptions import SetupError
from faststream.response import Response

if TYPE_CHECKING:
    from typing import Protocol

    from fast_depends.library.serializer import SerializerProto

    class _ResponseSchema(Protocol):
        def get_reply_payload(self) -> tuple[dict[str, Any], str | None]: ...


BINARY_CONTENT_TYPE = "application/octet-stream"
ReplyPayloads = dict[str | None, list[dict[str, Any]]]

_DEFINITIONS = ("$defs", "definitions")
_UNION_TYPES = frozenset({Union, UnionType})
_CONTAINERS = (
    frozenset({list, tuple, set, frozenset, dict, deque, Mapping, Sequence})
    | _UNION_TYPES
)
_ANNOTATIONS = frozenset({
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
})


def parse_handler_params(call: "CallModel", prefix: str = "") -> dict[str, Any]:
    """Describe the same external body parameters used by message binding."""
    binding = BodyBinding(call)
    if not binding.params:
        return {"title": "EmptyPayload", "type": "null"}

    serializer = call.serializer_cls
    if serializer is None:
        msg = "AsyncAPI requires a serializer with JSON Schema support."
        raise SetupError(msg)
    return _payload_schema(serializer, list(binding.params), prefix)


def generic_response_type(annotation: Any) -> Any:
    """Follow the generic encoder through containers, leaving model fields intact."""
    origin = get_origin(annotation)
    if origin is Annotated:
        base, *metadata = get_args(annotation)
        result = generic_response_type(base)
        if result is Any and base is not Any:
            return Any
        keep = [
            m for m in metadata if not isinstance(m, (PlainSerializer, WrapSerializer))
        ]
        if result is not base or len(keep) != len(metadata):
            return Annotated[(result, *keep)] if keep else result
    elif origin in _CONTAINERS:
        args = get_args(annotation)
        if origin in _UNION_TYPES:
            # Pydantic silently drops opaque Response members from unions.
            if any(_is_response_type(arg) for arg in args):
                return Any
            origin = Union
        normalized = tuple(generic_response_type(arg) for arg in args)
        if any(a is not b for a, b in zip(args, normalized, strict=True)):
            return origin[normalized]
    return annotation


def _is_response_type(annotation: Any) -> bool:
    if get_origin(annotation) is Annotated:
        annotation = get_args(annotation)[0]
    return isinstance(annotation, type) and issubclass(annotation, Response)


def parse_handler_response(
    call: "CallModel | _ResponseSchema",
) -> tuple[dict[str, Any], str | None]:
    """Describe the handler result with the configured serializer or FastAPI."""
    try:
        if not isinstance(call, CallModel):
            return call.get_reply_payload()
        serializer = call.serializer
        if serializer is None:
            return {}, None
        annotation = serializer.response_option["return"].field_type
        if isinstance(call.serializer_cls, PydanticSerializer):
            result = generic_response_type(annotation)
            if result is not annotation:
                serializer = call.serializer_cls(
                    name=serializer.name, options=[], response_type=result
                )
        return serializer.get_response_schema() or {}, response_content_type(annotation)
    except (
        NotImplementedError,
        PydanticInvalidForJsonSchema,
        PydanticSchemaGenerationError,
        PydanticOmit,
    ):
        # A custom serializer may omit schemas, and an opaque Response has none.
        return {}, None
    except PydanticUserError as exc:
        if exc.code == "class-not-fully-defined":
            return {}, None
        raise
    except TypeError as exc:
        # MsgSpec raises TypeError for unsupported types and unions. Never
        # suppress errors from a user-provided schema hook or another backend.
        if isinstance(call, CallModel) and _unsupported_msgspec_type(
            call.serializer_cls, exc
        ):
            return {}, None
        raise


def _unsupported_msgspec_type(
    serializer: "SerializerProto | None", exc: TypeError
) -> bool:
    try:
        from fast_depends.msgspec import MsgSpecSerializer  # ruff: ignore[import-outside-top-level]
    except ImportError:
        return False
    return isinstance(serializer, MsgSpecSerializer) and (
        serializer.schema_hook is None
        # A hook can decline a custom type by raising NotImplementedError.
        or str(exc).startswith("Generating JSON schema for custom types requires")
    )


def response_content_type(annotation: Any) -> str | None:
    """The default codec passes through bytes and sends strings as plain text."""
    origin = get_origin(annotation)
    if origin is Annotated:
        return response_content_type(get_args(annotation)[0])
    if origin is Literal:
        types = (type(value) for value in get_args(annotation) if value is not None)
    elif origin in _UNION_TYPES:
        types = (arg for arg in get_args(annotation) if arg is not type(None))
    else:
        if isinstance(annotation, type):
            if issubclass(annotation, str):
                return ContentTypes.TEXT.value
            if issubclass(annotation, bytes):
                return BINARY_CONTENT_TYPE
        return None

    content_types = {response_content_type(arg) for arg in types}
    return content_types.pop() if len(content_types) == 1 else None


def payload_schema(
    serializer: "SerializerProto",
    annotation: Any,
    prefix: str = "",
) -> dict[str, Any]:
    """Describe the declared payload type for the generic publisher encoder."""
    return _payload_schema(serializer, [OptionItem("payload", annotation)], prefix)


def _payload_schema(
    serializer: "SerializerProto", options: list[OptionItem], prefix: str
) -> dict[str, Any]:
    model_serializer = serializer(
        name=f"{prefix}:Payload",
        options=options,
        response_type=Parameter.empty,
    )
    single = options[0] if len(options) == 1 else None
    document = model_serializer.get_schema()
    root = _schema_root(document)
    properties = root.get("properties", {})
    emitted_name = next(iter(properties)) if len(properties) == 1 else None
    schema = process_schema(document, embed=single is not None)
    body = prepare_payload(schema, prefix=prefix)
    if single is not None:
        title = _field_title(single)
        if (
            "$ref" not in schema
            and emitted_name is not None
            and body.get("title") == emitted_name.replace("_", " ").title()
            and title != body.get("title")
        ):
            body["title"] = f"{prefix}:Payload"
    return body


def prepare_payload(schema: dict[str, Any], *, prefix: str) -> dict[str, Any]:
    """Keep native schema metadata while giving the payload a component name."""
    body = deepcopy(schema)
    if "$id" in body:
        body.setdefault("title", f"{prefix}:Payload")
        return body
    definitions = {key: body.pop(key) for key in _DEFINITIONS if key in body}
    reference = body.get("$ref")
    if isinstance(reference, str) and reference.startswith("#/"):
        target = _lookup_reference(schema, reference)
        path = unquote(reference[2:]).split("/")
        retained = len(path) > 2 and path[0] in _DEFINITIONS
        if (
            not retained
            and isinstance(target, dict)
            and target is not schema
            and "$id" not in target
        ):
            siblings = {k: v for k, v in body.items() if k != "$ref"}
            if siblings.keys() - _ANNOTATIONS:
                body = {
                    **siblings,
                    "allOf": [deepcopy(target), *siblings.get("allOf", [])],
                }
            else:
                body = {**deepcopy(target), **siblings}
    body.setdefault("title", f"{prefix}:Payload")
    for key, values in definitions.items():
        # Reuse the payload component only when its definition is unchanged.
        if isinstance(reference, str) and reference.startswith(f"#/{key}/"):
            name = (
                unquote(reference[len(key) + 3 :]).replace("~1", "/").replace("~0", "~")
            )
            if name == body["title"] and values.get(name) == body:
                values.pop(name, None)
        if values:
            body[key] = values
    return body


def _lookup_reference(document: dict[str, Any], reference: str) -> dict[str, Any] | None:
    if not reference.startswith("#/"):
        return None
    target: Any = document
    for raw_token in unquote(reference[2:]).split("/"):
        if target is not document and isinstance(target, dict) and "$id" in target:
            return None
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(target, dict):
            target = target.get(token)
        elif isinstance(target, list) and token.isdigit() and int(token) < len(target):
            target = target[int(token)]
        else:
            return None
    return target if isinstance(target, dict) else None


def _schema_root(document: dict[str, Any]) -> dict[str, Any]:
    root = document
    seen: set[str] = set()
    while isinstance(reference := root.get("$ref"), str) and reference not in seen:
        seen.add(reference)
        if "$id" in root or not reference.startswith("#/"):
            break
        target = _lookup_reference(document, reference)
        if not isinstance(target, dict):
            break
        root = target
    return root


def _field_title(parameter: "OptionItem") -> str | None:
    annotation = parameter.field_type
    metadata: Sequence[Any] = (
        get_args(annotation)[1:] if get_origin(annotation) is Annotated else ()
    )
    values = (*metadata, parameter.default_value)
    # Pydantic applies schema extras after merging field titles.
    for value in reversed(values):
        extra = getattr(value, "json_schema_extra", None)
        if isinstance(extra, dict) and isinstance(title := extra.get("title"), str):
            return title
    for value in reversed(values):
        extra = getattr(value, "extra_json_schema", None)
        if isinstance(extra, dict) and isinstance(title := extra.get("title"), str):
            return title
        if isinstance(title := getattr(value, "title", None), str):
            return title
    return None
