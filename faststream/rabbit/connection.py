from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, TypeAlias

from faststream._internal.constants import EMPTY
from faststream.exceptions import SetupError

if TYPE_CHECKING:
    from aio_pika.abc import AbstractRobustConnection


@dataclass(eq=False, frozen=True, slots=True, kw_only=True)
class _ConnectionOptions:
    name: str | None = None
    timeout: float | None = EMPTY
    heartbeat: int | None = None
    reconnect_interval: float | None = None
    fail_fast: bool | None = None


@dataclass(eq=False, frozen=True, slots=True, kw_only=True)
class Connection(_ConnectionOptions):
    """Share one dedicated connection among endpoints using this instance."""


@dataclass(eq=False, frozen=True, slots=True, kw_only=True)
class ConnectionPool(_ConnectionOptions):
    """Open connections on demand, optionally limiting the pool size."""

    max_size: int | None = None

    def __post_init__(self) -> None:
        if self.max_size is None:
            return
        if type(self.max_size) is not int or self.max_size < 1:
            msg = "Connection pool max_size must be a positive integer or None."
            raise SetupError(msg)


class ConnectionProvider(Protocol):
    """An application-owned source of connections to the broker's virtual host."""

    __slots__ = ()

    def acquire(self) -> AbstractAsyncContextManager["AbstractRobustConnection"]: ...


ConnectionSource: TypeAlias = Connection | ConnectionPool | ConnectionProvider
