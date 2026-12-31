import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from aio_pika.pool import Pool

from faststream.exceptions import IncorrectState
from faststream.rabbit.connection import Connection, ConnectionPool

from .state import ConnectedState, ConnectionState, EmptyConnectionState

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable
    from contextlib import AbstractAsyncContextManager

    from aio_pika import RobustConnection
    from aio_pika.abc import AbstractRobustConnection

    from faststream.rabbit.connection import ConnectionSource


async def _missing_factory(_: Connection | ConnectionPool | None) -> "RobustConnection":
    msg = "No RabbitMQ connection factory configured."
    raise IncorrectState(msg)


class ConnectionManager:
    """Own resources created from connection settings for one broker run."""

    __slots__ = (
        "__dedicated",
        "__factory",
        "__locks",
        "__pools",
        "__stack",
        "__state",
        "__subscribers",
        "default_pool",
    )

    def __init__(
        self,
        factory: "Callable[[Connection | ConnectionPool | None], Awaitable[RobustConnection]]" = _missing_factory,
        *,
        default_pool: ConnectionPool | None = None,
    ) -> None:
        self.__factory = factory
        self.default_pool = default_pool
        self.__subscribers: dict[ConnectionPool, _SubscriberPool] = {}
        self.__state: ConnectionState = EmptyConnectionState()
        self.__dedicated: dict[Connection, RobustConnection] = {}
        self.__pools: dict[ConnectionPool, Pool[AbstractRobustConnection]] = {}
        self.__stack = AsyncExitStack()
        self.__locks: dict[Connection, asyncio.Lock] = {}

    @property
    def primary(self) -> "RobustConnection":
        return self.__state.connection

    def bind(self, connection: "RobustConnection") -> None:
        """Accept an existing connection without taking ownership of it."""
        self.__state = ConnectedState(connection)

    def unbind(self) -> None:
        self.__state = EmptyConnectionState()

    async def open(self, source: Connection | None = None) -> "RobustConnection":
        """Create a connection owned by the broker until shutdown."""
        connection = await self.__factory(source)
        self.__stack.push_async_callback(connection.close)
        return connection

    def pool(self, source: ConnectionPool) -> "Pool[AbstractRobustConnection]":
        pool: Pool[AbstractRobustConnection] | None = self.__pools.get(source)
        if pool is None:
            pool = Pool(self.__factory, source, max_size=source.max_size)
            self.__stack.push_async_callback(pool.close)
            self.__pools[source] = pool
        return pool

    def acquire_subscriber(
        self,
        source: Connection | ConnectionPool | None,
    ) -> "AbstractAsyncContextManager[AbstractRobustConnection]":
        if source is None:
            source = self.default_pool
        if not isinstance(source, ConnectionPool) or source.max_size is None:
            return self.acquire(source)

        if (subscribers := self.__subscribers.get(source)) is None:
            self._ensure_connected()
            subscribers = _SubscriberPool(self.pool(source), source.max_size)
            self.__subscribers[source] = subscribers
        return subscribers.acquire()

    def _ensure_connected(self) -> None:
        if (
            isinstance(self.__state, EmptyConnectionState)
            and self.default_pool not in self.__pools
        ):
            msg = "You should connect broker first."
            raise IncorrectState(msg)

    @asynccontextmanager
    async def acquire(
        self,
        source: "ConnectionSource | None",
    ) -> "AsyncGenerator[AbstractRobustConnection, None]":
        if source is None:
            source = self.default_pool
        if source is None:
            yield self.primary
            return

        self._ensure_connected()
        if isinstance(source, Connection):
            if source not in self.__dedicated:
                async with self.__locks.setdefault(source, asyncio.Lock()):
                    if source not in self.__dedicated:
                        self.__dedicated[source] = await self.open(source)
            yield self.__dedicated[source]
        elif isinstance(source, ConnectionPool):
            async with self.pool(source).acquire() as borrowed:
                yield borrowed
        else:
            async with source.acquire() as external:
                yield external

    async def close(self) -> None:
        try:
            await self.__stack.aclose()
        finally:
            self.unbind()
            self.__dedicated.clear()
            self.__pools.clear()
            self.__subscribers.clear()
            self.__locks.clear()


@dataclass(slots=True)
class _Lease:
    connection: "AbstractRobustConnection"
    stack: AsyncExitStack
    users: int = 0


class _SubscriberPool:
    """Assign subscribers in start order and hold each lease until its last user stops."""

    __slots__ = ("__leases", "__lock", "__next", "__pool", "__size")

    def __init__(self, pool: "Pool[AbstractRobustConnection]", size: int) -> None:
        self.__pool = pool
        self.__size = size
        self.__leases: dict[int, _Lease] = {}
        self.__next = 0
        self.__lock = asyncio.Lock()

    @asynccontextmanager
    async def acquire(self) -> "AsyncGenerator[AbstractRobustConnection, None]":
        async with self.__lock:
            index = self.__next
            if (lease := self.__leases.get(index)) is None:
                stack = AsyncExitStack()
                connection = await stack.enter_async_context(self.__pool.acquire())
                self.__leases[index] = lease = _Lease(connection, stack)
            lease.users += 1
            self.__next = (index + 1) % self.__size

        try:
            yield lease.connection
        finally:
            lease.users -= 1
            if not lease.users:
                del self.__leases[index]
                await lease.stack.aclose()
