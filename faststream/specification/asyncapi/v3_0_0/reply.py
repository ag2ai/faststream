from dataclasses import dataclass
from typing import Any

from faststream.specification.asyncapi.message import (
    BINARY_CONTENT_TYPE,
    ReplyPayloads,
    prepare_payload,
)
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
    payloads: ReplyPayloads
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
        keys = ["Message", *(f"Message:{i}" for i in range(2, len(self.payloads) + 1))]
        while name in channels or any(f"{name}:{key}" in messages for key in keys):
            index += 1
            name = f"{base}:{index}"

        channel_messages: dict[str, Message | Reference] = {}
        for key, (content_type, variants) in zip(
            keys, self.payloads.items(), strict=True
        ):
            title = f"{name}:{key}"
            payloads = [
                _register_payload(p, title, schemas, content_type) for p in variants
            ]
            messages[title] = Message(
                title=title,
                contentType=content_type,
                payload=payloads[0] if len(payloads) == 1 else {"anyOf": payloads},
            )
            channel_messages[key] = Reference(**ref("components", "messages", title))

        channels[name] = Channel(
            description=None if self.header else self.address_description,
            servers=channels[self.channel_key].servers,
            messages=channel_messages,
        )
        self.operation.reply = OperationReply(
            address=OperationReplyAddress(
                location=f"$message.header#/{self.header}",
                description=self.address_description,
            )
            if self.header
            else None,
            channel=Reference(**ref("channels", name)),
            messages=[
                Reference(**ref("channels", name, "messages", key)) for key in keys
            ],
        )


def _register_payload(
    payload: dict[str, Any],
    prefix: str,
    schemas: dict[str, dict[str, Any]],
    content_type: str | None,
) -> dict[str, Any]:
    if not payload or payload == {"type": "null"}:
        return payload

    prepared = prepare_payload(payload, prefix=prefix)
    if content_type == BINARY_CONTENT_TYPE:
        # The default codec passes raw bytes through, bypassing JSON serialization.
        for variant in prepared.get("anyOf", [prepared]):
            if isinstance(variant, dict) and variant.get("type") == "string":
                variant.pop("contentEncoding", None)
                variant["format"] = "binary"
    return register_payload(
        prepared,
        name=prepared["title"],
        namespace=prefix,
        components=schemas,
        fallback_name=f"{prepared['title']}:Reply",
    )
