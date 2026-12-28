from typing import TYPE_CHECKING, Protocol, TypeAlias

from typing_extensions import TypeVar as TypeVar313

from faststream._internal.types import MsgType
from faststream.response import PublishCommand

if TYPE_CHECKING:
    from faststream.message import StreamMessage


TraceAttributes: TypeAlias = dict[str, int | str | bytes | None]

PublishCommandType_contra = TypeVar313(
    "PublishCommandType_contra",
    bound=PublishCommand,
    default=PublishCommand,
    contravariant=True,
)


class TelemetrySettingsProvider(Protocol[MsgType, PublishCommandType_contra]):
    __slots__ = ()

    messaging_system: str

    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[MsgType]",
    ) -> TraceAttributes: ...

    def get_consume_destination_name(
        self,
        msg: "StreamMessage[MsgType]",
    ) -> str: ...

    def get_publish_attrs_from_cmd(
        self,
        cmd: PublishCommandType_contra,
    ) -> TraceAttributes: ...

    def get_publish_destination_name(
        self,
        cmd: PublishCommandType_contra,
    ) -> str: ...
