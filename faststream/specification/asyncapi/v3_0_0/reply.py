from dataclasses import dataclass
from typing import Any

from faststream.specification.asyncapi.message import prepare_payload
from faststream.specification.asyncapi.utils import (
    clear_key,
    move_schema_refs,
    pop_schema_definitions,
    ref,
)

from .schema import (
    Channel,
    Message,
    Operation,
    OperationReply,
    OperationReplyAddress,
    Reference,
)


@dataclass(slots=True)
class Reply:
    operation: Operation
    channel_key: str
    payloads: list[dict[str, Any]]
    content_type: str | None
    header: str | None

    def register(
        self,
        channels: dict[str, Channel],
        messages: dict[str, Message],
        schemas: dict[str, dict[str, Any]],
    ) -> None:
        """Allocate a reply after all declared channels and schemas have their names."""
        base = f"{self.channel_key}:Reply"
        name = base
        index = 1
        while name in channels or f"{name}:Message" in messages:
            index += 1
            name = f"{base}:{index}"

        title = f"{name}:Message"
        payloads = [_register_payload(p, title, schemas) for p in self.payloads]
        messages[title] = Message(
            title=title,
            contentType=self.content_type,
            payload=payloads[0] if len(payloads) == 1 else {"anyOf": payloads},
        )
        channels[name] = Channel(
            servers=channels[self.channel_key].servers,
            messages={"Message": Reference(**ref("components", "messages", title))},
        )
        self.operation.reply = OperationReply(
            address=OperationReplyAddress(location=f"$message.header#/{self.header}")
            if self.header
            else None,
            channel=Reference(**ref("channels", name)),
            messages=[Reference(**ref("channels", name, "messages", "Message"))],
        )


def _register_payload(
    payload: dict[str, Any],
    prefix: str,
    schemas: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if not payload or payload == {"type": "null"}:
        return payload

    prepared = prepare_payload(payload, prefix=prefix)
    base = clear_key(prepared["title"])
    name = base
    index = 0
    while True:
        body = move_schema_refs(
            prepared, root_name=prefix, components=schemas, component_name=name
        )
        definitions = pop_schema_definitions(body)
        if name not in schemas or schemas[name] == body:
            schemas.update(definitions)
            schemas[name] = body
            return ref("components", "schemas", name)
        index += 1
        name = f"{base}:Reply" if index == 1 else f"{base}:Reply:{index}"
