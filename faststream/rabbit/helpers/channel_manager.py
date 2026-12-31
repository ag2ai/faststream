import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from typing import TYPE_CHECKING, Optional, Protocol, cast
from weakref import WeakValueDictionary

import anyio

from faststream.rabbit.schemas import Channel

from .connection_manager import ConnectionManager

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable
    from contextlib import AbstractAsyncContextManager

    import aio_pika
    from aio_pika.abc import AbstractRobustConnection

    from faststream.rabbit.connection import Connection, ConnectionPool, ConnectionSource


class ChannelManager(Protocol):
    __slots__ = ()

    def connect(self, connection: "aio_pika.RobustConnection") -> None: ...

    def disconnect(self) -> None: ...

    @property
    def default_pool(self) -> "ConnectionPool | None": ...

    def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AbstractAsyncContextManager[aio_pika.RobustChannel]": ...

    def acquire_subscriber(
        self,
        *,
        connection: "Connection | ConnectionPool | None",
        channel: "Channel | None",
    ) -> "AbstractAsyncContextManager[tuple[AbstractRobustConnection, aio_pika.RobustChannel]]": ...

    def invalidate(self, channel: "aio_pika.RobustChannel") -> None: ...

    async def get_channel(
        self,
        channel: Optional["Channel"] = None,
    ) -> "aio_pika.RobustChannel":
        """Declare a channel."""
        ...


class FakeChannelManager(ChannelManager):
    __slots__ = ()

    def connect(self, connection: "aio_pika.RobustConnection") -> None:
        raise NotImplementedError

    def disconnect(self) -> None:
        raise NotImplementedError

    @property
    def default_pool(self) -> "ConnectionPool | None":
        raise NotImplementedError

    def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AbstractAsyncContextManager[aio_pika.RobustChannel]":
        raise NotImplementedError

    def acquire_subscriber(
        self,
        *,
        connection: "Connection | ConnectionPool | None",
        channel: "Channel | None",
    ) -> "AbstractAsyncContextManager[tuple[AbstractRobustConnection, aio_pika.RobustChannel]]":
        raise NotImplementedError

    def invalidate(self, channel: "aio_pika.RobustChannel") -> None:
        raise NotImplementedError

    async def get_channel(
        self,
        channel: Optional["Channel"] = None,
    ) -> "aio_pika.RobustChannel":
        raise NotImplementedError


class ChannelManagerImpl(ChannelManager):
    __slots__ = (
        "__channels",
        "__connection",
        "__default_channel",
        "__locks",
        "__primary",
        "on_channel_close",
    )

    def __init__(
        self,
        default_channel: Optional["Channel"] = None,
        *,
        connections: "ConnectionManager | None" = None,
    ) -> None:
        self.__connection = connections or ConnectionManager()
        self.__default_channel = default_channel or Channel()
        self.__channels: dict[
            tuple[AbstractRobustConnection, Channel, bool], aio_pika.RobustChannel
        ] = {}
        self.__primary: aio_pika.RobustChannel | None = None
        self.__locks: WeakValueDictionary[
            tuple[AbstractRobustConnection, Channel, bool], asyncio.Lock
        ] = WeakValueDictionary()
        self.on_channel_close: Callable[[aio_pika.RobustChannel], None] | None = None

    def connect(self, connection: "aio_pika.RobustConnection") -> None:
        self.__connection.bind(connection)

    def disconnect(self) -> None:
        self.__connection.unbind()
        self.__primary = None
        self.__channels.clear()

    async def close(self) -> None:
        async with AsyncExitStack() as stack:
            for ch in self.__channels.values():
                if not ch.is_closed:
                    stack.push_async_callback(ch.close)

    def invalidate(self, channel: "aio_pika.RobustChannel") -> None:
        for key, ch in self.__channels.items():
            if ch is channel:
                self._forget(key, ch)
                break

    def _forget(
        self,
        key: "tuple[AbstractRobustConnection, Channel, bool]",
        channel: "aio_pika.RobustChannel",
    ) -> None:
        if self.__channels.get(key) is channel:
            del self.__channels[key]
            if self.__primary is channel:
                self.__primary = None
            if self.on_channel_close is not None:
                self.on_channel_close(channel)

    @property
    def default_pool(self) -> "ConnectionPool | None":
        return self.__connection.default_pool

    @asynccontextmanager
    async def acquire_subscriber(
        self,
        *,
        connection: "Connection | ConnectionPool | None",
        channel: "Channel | None",
    ) -> "AsyncGenerator[tuple[AbstractRobustConnection, aio_pika.RobustChannel], None]":
        async with self.__connection.acquire_subscriber(connection) as physical:
            yield (
                physical,
                await self._get_channel(physical, channel or self.__default_channel),
            )

    @asynccontextmanager
    async def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AsyncGenerator[aio_pika.RobustChannel, None]":
        async with self.__connection.acquire(connection) as physical:
            yield await self._get_channel(
                physical, channel or self.__default_channel, rpc=rpc
            )

    @property
    def primary(self) -> "aio_pika.RobustChannel | None":
        return self.__primary

    async def get_channel(
        self,
        channel: Optional["Channel"] = None,
    ) -> "aio_pika.RobustChannel":
        if channel is None and self.__primary is not None:
            return self.__primary
        return await self._get_channel(
            self.__connection.primary, channel or self.__default_channel
        )

    async def _get_channel(
        self,
        connection: "AbstractRobustConnection",
        channel: Channel,
        *,
        rpc: bool = False,
    ) -> "aio_pika.RobustChannel":
        key = connection, channel, rpc
        if (cached := self.__channels.get(key)) is not None:
            return cached

        async with self.__locks.setdefault(key, asyncio.Lock()):
            if (cached := self.__channels.get(key)) is not None:
                return cached

            ch = await _open_channel(connection, channel, rpc=rpc)
            if (
                not rpc
                and self.default_pool is None
                and channel is self.__default_channel
                and connection is self.__connection.primary
            ):
                self.__primary = ch
            self.__channels[key] = ch
            _watch_close(connection, ch, lambda: self._forget(key, ch))
            return ch


async def _open_channel(
    connection: "AbstractRobustConnection",
    channel: Channel,
    *,
    rpc: bool,
) -> "aio_pika.RobustChannel":
    ch = cast(
        "aio_pika.RobustChannel",
        await connection.channel(
            channel_number=None if rpc else channel.channel_number,
            publisher_confirms=channel.publisher_confirms,
            on_return_raises=channel.on_return_raises,
        ),
    )
    if channel.prefetch_count:
        async with AsyncExitStack() as rollback:
            rollback.push_async_callback(_close_channel, ch)
            await ch.set_qos(
                prefetch_count=channel.prefetch_count,
                global_=channel.global_qos,
            )
            rollback.pop_all()
    return ch


async def _close_channel(channel: "aio_pika.RobustChannel") -> None:
    with anyio.move_on_after(1, shield=True):
        await channel.close()


def _watch_close(
    connection: "AbstractRobustConnection",
    channel: "aio_pika.RobustChannel",
    forget: "Callable[[], None]",
) -> None:
    # Transient transport loss must preserve the robust channel during recovery.
    futures = (
        asyncio.ensure_future(channel.closed()),
        asyncio.ensure_future(connection.closed()),
    )

    def on_close(_: object) -> None:
        for future in futures:
            future.remove_done_callback(on_close)
        forget()

    for future in futures:
        future.add_done_callback(on_close)
