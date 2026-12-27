from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from typing_extensions import override

from faststream.exceptions import IncorrectState

if TYPE_CHECKING:
    from aio_pika import RobustConnection
    from aio_pika.pool import Pool


class ConnectionState(Protocol):
    __slots__ = ()

    @property
    def connection(self) -> "RobustConnection": ...

    def acquire(self) -> "AbstractAsyncContextManager[RobustConnection]": ...


class EmptyConnectionState(ConnectionState):
    __slots__ = ()

    @property
    @override
    def connection(self) -> "RobustConnection":
        msg = "You should connect broker first."
        raise IncorrectState(msg)

    @override
    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator["RobustConnection", None]:
        msg = "You should connect broker first."
        raise IncorrectState(msg)
        yield  # pragma: no cover


@dataclass(slots=True)
class ConnectedState(ConnectionState):
    connection: "RobustConnection"

    @override
    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator["RobustConnection", None]:
        yield self.connection


@dataclass(slots=True)
class PooledConnectionState(ConnectionState):
    pool: "Pool[RobustConnection]"

    @property
    @override
    def connection(self) -> "RobustConnection":
        msg = "Pooled connections must be acquired with 'acquire()'."
        raise IncorrectState(msg)

    @override
    def acquire(self) -> "AbstractAsyncContextManager[RobustConnection]":
        return self.pool.acquire()
