import inspect
from collections.abc import Callable, Iterable
from dataclasses import dataclass, fields
from datetime import timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, cast, get_args, get_origin

from fast_depends.library.serializer import OptionItem
from fast_depends.pydantic import PydanticSerializer
from fast_depends.utils import get_typed_annotation
from fastapi import params
from fastapi.datastructures import DefaultPlaceholder
from fastapi.dependencies.models import Dependant
from fastapi.dependencies.utils import (
    get_dependant,
    get_parameterless_sub_dependant,
    get_typed_annotation as resolve_annotation,
    get_typed_signature,
)
from fastapi.encoders import ENCODERS_BY_TYPE
from pydantic import Field, PlainSerializer, TypeAdapter
from pydantic.fields import FieldInfo
from pydantic.json_schema import GenerateJsonSchema
from typing_extensions import override

from faststream._internal._compat import PYDANTIC_V2, PydanticUndefined
from faststream.specification.asyncapi.message import generic_response_type

if TYPE_CHECKING:
    from fastapi.dependencies import models
    from pydantic.fields import ModelField  # type: ignore[attr-defined]
    from pydantic.json_schema import JsonSchemaValue


# jsonable_encoder uses numbers for these scalar values outside Pydantic models.
_ENCODED_TYPES: dict[type, Any] = {
    tp: Annotated[tp, PlainSerializer(ENCODERS_BY_TYPE[tp], return_type=float)]
    for tp in (Decimal, timedelta)
}


class _ResponseSchema(GenerateJsonSchema):
    """Include numeric timestamps in serialization schemas on Pydantic 2.12."""

    @override
    def generate_inner(self, schema: Any) -> "JsonSchemaValue":
        result = super().generate_inner(schema)
        if (
            schema["type"] in {"date", "datetime", "time", "timedelta"}
            and self._config.ser_json_temporal in {"seconds", "milliseconds"}
            and result.get("format") in {"date", "date-time", "time", "duration"}
        ):
            result["type"] = "number"
            del result["format"]
        return result


@dataclass(frozen=True, slots=True)
class _ResponseModel:
    model: Any
    by_alias: bool


class _FastStreamDependant(Dependant):
    """FastAPI dependant extended with fields required by FastStream."""

    __slots__ = ("custom_fields", "flat_params", "serializer_cls")

    serializer_cls: PydanticSerializer
    custom_fields: dict[str, Any]
    flat_params: list[OptionItem]

    def get_response_schema(self) -> dict[str, Any] | None:
        """Resolve the response only when the AsyncAPI 3 operation can reply."""
        if self.call is None:
            return None
        response = getattr(self.call, FASTSTREAM_FASTAPI_PLUGIN_DECORATOR_MARKER, None)
        if isinstance(response, _ResponseModel) and not isinstance(
            response.model, DefaultPlaceholder
        ):
            if response.model is None:
                return None
            annotation = response.model
            by_alias = response.by_alias
        else:
            # Without a response field FastAPI calls jsonable_encoder with its defaults.
            try:
                annotation = inspect.signature(self.call).return_annotation
                if annotation is inspect.Signature.empty:
                    return None
                globalns = getattr(inspect.unwrap(self.call), "__globals__", {})
                annotation = resolve_annotation(annotation, globalns)
            except NameError:
                return None
            annotation = generic_response_type(annotation, overrides=_ENCODED_TYPES)
            by_alias = True

        return TypeAdapter(annotation).json_schema(
            mode="serialization", by_alias=by_alias, schema_generator=_ResponseSchema
        )


def _extend_fastapi_dependant(dependant: Dependant) -> _FastStreamDependant:
    """Copy a native FastAPI dependant into an extensible subclass."""
    return _FastStreamDependant(**{
        field.name: getattr(dependant, field.name)
        for field in fields(dependant)
        if field.init
    })


def get_fastapi_dependant(
    orig_call: Callable[..., Any],
    dependencies: Iterable["params.Depends"],
) -> Any:
    """Generate FastStream-Compatible FastAPI Dependant object."""
    dependent = get_fastapi_native_dependant(
        orig_call=orig_call,
        dependencies=dependencies,
    )

    return _patch_fastapi_dependent(dependent)


def get_fastapi_native_dependant(
    orig_call: Callable[..., Any],
    dependencies: Iterable["params.Depends"],
) -> Any:
    """Generate native FastAPI Dependant."""
    dependent = get_dependant(
        path="",
        call=orig_call,
    )

    for depends in list(dependencies)[::-1]:
        dependent.dependencies.insert(
            0,
            get_parameterless_sub_dependant(depends=depends, path=""),
        )

    return dependent


def _patch_fastapi_dependent(dependant: "models.Dependant") -> "models.Dependant":
    """Patch FastAPI by adding fields for AsyncAPI schema generation."""
    dependant = _extend_fastapi_dependant(dependant)
    params = dependant.query_params + dependant.body_params

    for d in dependant.dependencies:
        params.extend(d.query_params + d.body_params)

    params_unique = {}

    call = dependant.call
    if is_faststream_decorated(call):
        call = getattr(call, "__wrapped__", call)
    globalns = getattr(call, "__globals__", {})

    for p in params:
        if p.name not in params_unique:
            info: Any = p.field_info if PYDANTIC_V2 else p

            field_data = {
                "default": ... if info.default is PydanticUndefined else info.default,
                "default_factory": info.default_factory,
                "alias": info.alias,
            }

            if PYDANTIC_V2:
                info = cast("FieldInfo", info)

                field_data.update(
                    {
                        "title": info.title,
                        "alias_priority": info.alias_priority,
                        "validation_alias": info.validation_alias,
                        "serialization_alias": info.serialization_alias,
                        "description": info.description,
                        "discriminator": info.discriminator,
                        "examples": info.examples,
                        "exclude": info.exclude,
                        "json_schema_extra": info.json_schema_extra,
                    },
                )

                f = next(
                    filter(
                        lambda x: isinstance(x, FieldInfo),
                        p.field_info.metadata or (),
                    ),
                    Field(**field_data),  # type: ignore[pydantic-field,unused-ignore]
                )

            else:
                info = cast("ModelField", info)

                field_data.update(
                    {
                        "title": info.field_info.title,
                        "description": info.field_info.description,
                        "discriminator": info.field_info.discriminator,
                        "exclude": info.field_info.exclude,
                        "gt": info.field_info.gt,
                        "ge": info.field_info.ge,
                        "lt": info.field_info.lt,
                        "le": info.field_info.le,
                    },
                )
                f = Field(**field_data)  # type: ignore[pydantic-field,unused-ignore]

            params_unique[p.name] = (
                get_typed_annotation(info.annotation, globalns, {}),
                f,
            )

    dependant.serializer_cls = PydanticSerializer(use_fastdepends_errors=False)

    dependant.custom_fields = {}
    dependant.flat_params = [
        OptionItem(field_name=name, field_type=type_, default_value=default)
        for name, (type_, default) in params_unique.items()
    ]

    return dependant


def has_forbidden_types(
    orig_call: Callable[..., Any],
    forbidden_types: tuple[Any, ...],
) -> set[Any]:
    """Check if faststream.Depends is used in the handler."""
    endpoint_signature = get_typed_signature(orig_call)
    signature_params = endpoint_signature.parameters

    founded_types = set()

    for param in signature_params.values():
        ann = param.annotation

        founded_buffer = set()
        has_fastapi_depends = False
        if ann is not inspect.Signature.empty and get_origin(ann) is Annotated:
            annotated_args = get_args(ann)

            for arg in annotated_args[1:]:
                if isinstance(arg, params.Depends):
                    has_fastapi_depends = True
                    continue

                for t in forbidden_types:
                    if isinstance(arg, t):
                        founded_buffer.add(t)

        if isinstance(param.default, params.Depends):
            has_fastapi_depends = True
            continue

        for t in forbidden_types:
            if isinstance(param.default, t):
                founded_buffer.add(t)

        if not has_fastapi_depends:
            founded_types |= founded_buffer

    return founded_types


FASTSTREAM_FASTAPI_PLUGIN_DECORATOR_MARKER = "__faststream_consumer__"


def is_faststream_decorated(func: object) -> bool:
    return bool(getattr(func, FASTSTREAM_FASTAPI_PLUGIN_DECORATOR_MARKER, False))


def mark_faststream_decorated(
    func: object, *, response_model: Any, by_alias: bool
) -> None:
    setattr(
        func,
        FASTSTREAM_FASTAPI_PLUGIN_DECORATOR_MARKER,
        _ResponseModel(response_model, by_alias),
    )
