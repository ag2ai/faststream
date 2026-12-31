from copy import deepcopy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, Optional, Protocol, TypeVar, cast

from faststream._internal.constants import EMPTY
from faststream.exceptions import SetupError
from faststream.rabbit.schemas import RabbitExchange, RabbitQueue

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from aio_pika import RobustChannel, RobustExchange, RobustQueue

    from faststream.rabbit.connection import ConnectionSource
    from faststream.rabbit.schemas import Channel

    from .channel_manager import ChannelManager


_Resource = TypeVar("_Resource")


class RabbitDeclarer(Protocol):
    """An utility class to declare RabbitMQ queues and exchanges."""

    __slots__ = ()

    def disconnect(self) -> None: ...

    def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AbstractAsyncContextManager[RobustChannel]": ...

    def invalidate(self, channel: "RobustChannel") -> None: ...

    async def declare_queue(
        self,
        queue: "RabbitQueue",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustQueue":
        """Declare a queue."""
        ...

    async def declare_exchange(
        self,
        exchange: "RabbitExchange",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustExchange":
        """Declare an exchange, parent exchanges and bind them each other."""
        ...


class FakeRabbitDeclarer(RabbitDeclarer):
    __slots__ = ()

    def disconnect(self) -> None:
        raise NotImplementedError

    def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AbstractAsyncContextManager[RobustChannel]":
        raise NotImplementedError

    def invalidate(self, channel: "RobustChannel") -> None:
        raise NotImplementedError

    async def declare_queue(
        self,
        queue: "RabbitQueue",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustQueue":
        raise NotImplementedError

    async def declare_exchange(
        self,
        exchange: "RabbitExchange",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustExchange":
        raise NotImplementedError


class RabbitDeclarerImpl(RabbitDeclarer):
    __slots__ = ("__channel_manager", "_exchanges", "_queues")

    def __init__(self, channel_manager: "ChannelManager") -> None:
        self.__channel_manager = channel_manager
        self._queues: dict[str, dict[RobustChannel, _CachedDeclaration[RobustQueue]]] = {}
        self._exchanges: dict[
            str, dict[RobustChannel, _CachedDeclaration[RobustExchange]]
        ] = {}

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(queues={list(self._queues.keys())}, exchanges={list(self._exchanges.keys())})"

    def acquire(
        self,
        *,
        connection: Optional["ConnectionSource"] = None,
        channel: Optional["Channel"] = None,
        rpc: bool = False,
    ) -> "AbstractAsyncContextManager[RobustChannel]":
        return self.__channel_manager.acquire(
            connection=connection, channel=channel, rpc=rpc
        )

    def disconnect(self) -> None:
        self._queues.clear()
        self._exchanges.clear()

    def invalidate(self, channel: "RobustChannel") -> None:
        self.__channel_manager.invalidate(channel)

    def forget_channel(self, channel: "RobustChannel") -> None:
        _evict(self._queues, channel)
        _evict(self._exchanges, channel)

    async def declare_queue(
        self,
        queue: "RabbitQueue",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustQueue":
        if declare is EMPTY:
            declare = queue.declare

        queue_name = queue.name
        if not declare:
            if physical is None:
                physical = await self.__channel_manager.get_channel(channel)
            if cached := self._queues.get(queue_name, {}).get(physical):
                return cached.resource
        durable = queue.durable
        exclusive = queue.exclusive
        auto_delete = queue.auto_delete
        arguments = deepcopy(queue.arguments or {})
        timeout = queue.timeout
        robust = queue.robust
        requested_settings: dict[str, Any] = {
            "durable": durable,
            "exclusive": exclusive,
            "auto_delete": auto_delete,
            "arguments": deepcopy(arguments),
        }
        # Empty names request independent generated queues (see issue #2034).
        if physical is None:
            physical = await self.__channel_manager.get_channel(channel)
        entries = self._queues.get(queue_name, {})
        cached = _lookup(
            entries,
            physical,
            RabbitQueue.__name__,
            queue_name,
            requested_settings,
            declare=declare,
        )
        if cached is not None:
            return cached.resource

        declared_queue = cast(
            "RobustQueue",
            await physical.declare_queue(
                name=queue_name,
                durable=durable,
                exclusive=exclusive,
                passive=not declare,
                auto_delete=auto_delete,
                arguments=arguments,
                timeout=timeout,
                robust=robust,
            ),
        )
        if queue_name:
            self._queues.setdefault(queue_name, {})[physical] = _CachedDeclaration(
                settings=requested_settings,
                resource=declared_queue,
                passive=not declare,
            )
        return declared_queue

    async def declare_exchange(
        self,
        exchange: "RabbitExchange",
        declare: bool = EMPTY,
        *,
        channel: Optional["Channel"] = None,
        physical: Optional["RobustChannel"] = None,
    ) -> "RobustExchange":
        exchange_name = exchange.name
        if not exchange_name:
            if physical is None:
                physical = await self.__channel_manager.get_channel(channel)
            return physical.default_exchange

        if declare is EMPTY:
            declare = exchange.declare
        if not declare:
            if physical is None:
                physical = await self.__channel_manager.get_channel(channel)
            if cached := self._exchanges.get(exchange_name, {}).get(physical):
                return cached.resource

        exchange_type = exchange.type
        durable = exchange.durable
        auto_delete = exchange.auto_delete
        arguments = deepcopy(exchange.arguments or {})
        timeout = exchange.timeout
        robust = exchange.robust
        requested_settings: dict[str, Any] = {
            "type": exchange_type,
            "durable": durable,
            "auto_delete": auto_delete,
            # Keep cache history independent of the client's mutable arguments.
            "arguments": deepcopy(arguments),
        }
        if physical is None:
            physical = await self.__channel_manager.get_channel(channel)
        entries = self._exchanges.get(exchange_name, {})
        cached = _lookup(
            entries,
            physical,
            RabbitExchange.__name__,
            exchange_name,
            requested_settings,
            declare=declare,
        )
        if cached is not None:
            return cached.resource

        declared_exchange = cast(
            "RobustExchange",
            await physical.declare_exchange(
                name=exchange_name,
                type=exchange_type.value,
                durable=durable,
                auto_delete=auto_delete,
                passive=not declare,
                arguments=arguments,
                timeout=timeout,
                robust=robust,
                internal=False,
            ),
        )
        entry = _CachedDeclaration(
            settings=requested_settings,
            resource=declared_exchange,
            passive=not declare,
        )
        await self._register_exchange(exchange, exchange_name, physical, entry)
        return declared_exchange

    async def _register_exchange(
        self,
        exchange: "RabbitExchange",
        exchange_name: str,
        physical: "RobustChannel",
        entry: "_CachedDeclaration[RobustExchange]",
    ) -> None:
        # Register before recursion so cyclic exchange bindings terminate.
        entries = self._exchanges.setdefault(exchange_name, {})
        cached = entries.get(physical)
        entries[physical] = entry
        if exchange.bind_to is None:
            return

        bound = False
        try:
            parent = await self.declare_exchange(exchange.bind_to, physical=physical)
            await entry.resource.bind(
                exchange=parent,
                routing_key=exchange.routing(),
                arguments=exchange.bind_arguments,
                timeout=exchange.timeout,
                robust=exchange.robust,
            )
            bound = True
        finally:
            # Failed or cancelled bindings must be retried (see issue #2034).
            if not bound and entries.get(physical) is entry:
                if cached is None:
                    entries.pop(physical)
                    if not entries and self._exchanges.get(exchange_name) is entries:
                        self._exchanges.pop(exchange_name)
                else:
                    entries[physical] = cached


@dataclass(slots=True)
class _CachedDeclaration(Generic[_Resource]):
    settings: dict[str, Any]
    resource: _Resource
    passive: bool


def _evict(
    cache: dict[str, dict["RobustChannel", _CachedDeclaration[_Resource]]],
    channel: "RobustChannel",
) -> None:
    for name, entries in tuple(cache.items()):
        entries.pop(channel, None)
        if not entries:
            del cache[name]


def _lookup(
    entries: dict["RobustChannel", _CachedDeclaration[_Resource]],
    physical: "RobustChannel",
    schema_type: str,
    object_name: str,
    requested_settings: dict[str, Any],
    *,
    declare: bool,
) -> _CachedDeclaration[_Resource] | None:
    cached = entries.get(physical)
    if declare:
        for entry in entries.values():
            if not entry.passive:
                _validate_declaration(
                    schema_type, object_name, entry.settings, requested_settings
                )
                break
        if cached and cached.passive and cached.settings != requested_settings:
            return None
    return cached


def _validate_declaration(
    schema_type: str,
    object_name: str,
    cached_settings: dict[str, Any],
    requested_settings: dict[str, Any],
) -> None:
    conflicting = tuple(
        setting
        for setting, value in requested_settings.items()
        if cached_settings[setting] != value
    )
    if conflicting:
        msg = (
            f"{schema_type} {object_name!r} is already declared with conflicting settings: "
            f"{', '.join(conflicting)}."
        )
        raise SetupError(msg)
