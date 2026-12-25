from dataclasses import dataclass
from typing import Any

from faststream.specification.asyncapi.message import prepare_payload
from faststream.specification.asyncapi.utils import ref, register_payload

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
    address_description: str | None = None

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
            description=None if self.header else self.address_description,
            servers=channels[self.channel_key].servers,
            messages={"Message": Reference(**ref("components", "messages", title))},
        )
        self.operation.reply = OperationReply(
            address=OperationReplyAddress(
                location=f"$message.header#/{self.header}",
                description=self.address_description,
            )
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
    return register_payload(
        prepared,
        name=prepared["title"],
        namespace=prefix,
        components=schemas,
        fallback_name=f"{prepared['title']}:Reply",
    )
