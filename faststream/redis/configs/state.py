from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING, Any, Generic

from redis.asyncio.client import Redis
from redis.asyncio.cluster import RedisCluster
from redis.asyncio.connection import ConnectionPool, SSLConnection
from redis.asyncio.sentinel import (
    Sentinel,
    SentinelManagedConnection,
    SentinelManagedSSLConnection,
)
from redis.cluster import (
    ClusterNode,
    RedisCluster as SyncRC,
)
from typing_extensions import TypeVar

from faststream.__about__ import __version__
from faststream._internal.utils.functions import run_in_executor
from faststream.exceptions import IncorrectState
from faststream.redis._compat import REDIS_V720, REDIS_V800
from faststream.redis.security import SSLContextConnection

if TYPE_CHECKING:
    from redis.asyncio.client import PubSub

if REDIS_V720:
    from redis.driver_info import DriverInfo


ClientT = TypeVar("ClientT")
PubSubT_co = TypeVar("PubSubT_co", covariant=True, default=Any)


def _get_driver_info(*, cluster: bool = False) -> dict[str, Any]:
    if REDIS_V800 or (REDIS_V720 and not cluster):
        return {
            "driver_info": DriverInfo(
                name="faststream",
                lib_version=__version__,
            )
        }
    return {
        "lib_name": "faststream",
        "lib_version": __version__,
    }


class ConnectionState(ABC, Generic[ClientT, PubSubT_co]):
    """Base connection state."""

    __slots__ = ("_client", "_connected", "_options")

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self._options = options or {}

        self._connected = False
        self._client: ClientT | None = None

    @property
    def client(self) -> ClientT:
        if not self._client:
            msg = "Connection is not available yet. Please, connect the broker first."
            raise IncorrectState(msg)

        return self._client

    @property
    def encoding(self) -> str:
        """The encoding Redis uses for channel names."""
        return self._options.get("encoding") or "utf-8"

    @property
    def encoding_errors(self) -> str:
        """The error handling Redis uses for channel names."""
        return self._options.get("encoding_errors") or "strict"

    def __bool__(self) -> bool:
        return self._connected

    @abstractmethod
    async def connect(self) -> ClientT: ...

    @abstractmethod
    def pubsub(self) -> PubSubT_co: ...

    async def disconnect(self) -> None:
        if self._client:
            await self._client.aclose()  # type: ignore[attr-defined]

        self._client = None
        self._connected = False


class RedisConnectionState(ConnectionState["Redis[bytes]", "PubSub"]):
    __slots__ = ()

    async def connect(self) -> "Redis[bytes]":
        connection_kwargs = self._options | _get_driver_info()
        pool_class = connection_kwargs.pop("connection_pool_class", ConnectionPool)

        pool = pool_class(**connection_kwargs)
        client: Redis[bytes] = Redis.from_pool(pool)  # type: ignore[attr-defined]

        self._client = client
        self._connected = True

        return client

    def pubsub(self) -> "PubSub":
        return self.client.pubsub()


class RedisSentinelConnectionState(RedisConnectionState):
    """Manage the Redis master client and the Sentinel discovery clients.

    The pool created by ``Sentinel.master_for`` discovers the current master
    on reconnect. Each Sentinel client has a separate pool to close on shutdown.
    """

    __slots__ = (
        "_exit_stack",
        "_master_name",
        "_sentinel_kwargs",
        "_sentinels",
    )

    def __init__(
        self,
        options: dict[str, Any] | None = None,
        *,
        sentinels: Sequence[tuple[str, int]],
        master_name: str,
        sentinel_kwargs: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(options)
        self._exit_stack = AsyncExitStack()
        self._sentinels = list(sentinels)
        self._master_name = master_name
        self._sentinel_kwargs = sentinel_kwargs

    async def connect(self) -> "Redis[bytes]":
        # ``host``/``port`` describe a single node and are meaningless for
        # Sentinel — the master address is discovered from the sentinels.
        connection_kwargs = {
            k: v for k, v in self._options.items() if k not in {"host", "port"}
        }
        connection_kwargs |= _get_driver_info()

        # Both rediss:// and security= supply a TLS connection class. The
        # connection must also discover the master before opening its socket.
        connection_class = connection_kwargs.get("connection_class")
        if connection_class is SSLConnection:
            connection_kwargs["connection_class"] = SentinelManagedSSLConnection
        elif isinstance(connection_class, type) and issubclass(
            connection_class, SSLContextConnection
        ):
            connection_kwargs["connection_class"] = type(
                "SentinelSSLContextConnection",
                (SentinelManagedConnection, connection_class),
                {},
            )

        # redis-py copies socket_* to discovery clients. Their Redis constructor
        # rejects socket_type and, on older versions, socket_read_size.
        master_only = (
            ("socket_type",) if REDIS_V800 else ("socket_type", "socket_read_size")
        )
        master_options = {
            key: connection_kwargs.pop(key)
            for key in master_only
            if key in connection_kwargs
        }
        manager = Sentinel(
            self._sentinels,
            sentinel_kwargs=dict(self._sentinel_kwargs)
            if self._sentinel_kwargs is not None
            else None,
            **connection_kwargs,
        )
        client: Redis[bytes] = manager.master_for(self._master_name, **master_options)

        # master_for owns only the data pool. Discovery uses separate clients.
        for node in (*manager.sentinels, client):
            if hasattr(node, "aclose"):
                self._exit_stack.push_async_callback(node.aclose)
            else:  # redis-py 5.0.0
                self._exit_stack.push_async_callback(
                    node.close, close_connection_pool=True
                )

        self._client = client
        self._connected = True

        return client

    async def disconnect(self) -> None:
        self._client = None
        self._connected = False
        await self._exit_stack.aclose()


class RedisClusterConnectionState(
    ConnectionState["RedisCluster[bytes]", "ClusterPubSubProxy"]
):
    """Manages a Redis Cluster connection lifecycle.

    Uses an **async** ``RedisCluster`` for List/Stream/KV commands and a
    **sync** ``redis.cluster.RedisCluster`` (wrapped via
    ``run_in_executor``) for Pub/Sub — the async client doesn't expose
    ``publish`` / ``pubsub`` until ``redis-py >= 8.0.0``.
    """

    __slots__ = ("_sync_cluster", "_thread_pool")

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        super().__init__(options)
        self._sync_cluster: Any = None
        self._thread_pool: ThreadPoolExecutor | None = None

    async def connect(self) -> "RedisCluster[bytes]":
        if self._connected:
            return self.client

        connection_kwargs = {k: v for k, v in self._options.items() if v is not None}
        connection_kwargs |= _get_driver_info(cluster=True)

        client: RedisCluster[bytes] = RedisCluster(**connection_kwargs)
        self._client = client
        self._connected = True
        return client

    async def disconnect(self) -> None:
        try:
            if self._sync_cluster is not None:
                await run_in_executor(self._thread_pool, self._sync_cluster.close)
        finally:
            self._sync_cluster = None
            if self._thread_pool is not None:
                self._thread_pool.shutdown(wait=False)
                self._thread_pool = None
            await super().disconnect()

    async def sync_publish(self, channel: str, body: bytes) -> int:
        sync = self._get_sync_cluster()
        return await run_in_executor(self._thread_pool, sync.publish, channel, body)

    def pubsub(self) -> "ClusterPubSubProxy":
        if not self._connected:
            msg = "Pub/Sub proxy is not available"
            raise IncorrectState(msg)

        sync = self._get_sync_cluster()
        assert self._thread_pool is not None
        return ClusterPubSubProxy(sync, self._thread_pool)

    def _get_sync_cluster(self) -> Any:
        if self._sync_cluster is not None:
            return self._sync_cluster

        raw = self._options
        nodes = [ClusterNode(n.host, n.port) for n in raw.get("startup_nodes", [])]
        if not nodes:
            host = raw.get("host", "127.0.0.1")
            port = int(raw.get("port", 6379))
            nodes.append(ClusterNode(host, port))

        self._sync_cluster = SyncRC(
            startup_nodes=nodes,
            password=raw.get("password"),
            username=raw.get("username"),
            socket_timeout=raw.get("socket_timeout"),
            socket_connect_timeout=raw.get("socket_connect_timeout"),
            **{k: v for k, v in raw.items() if k == "ssl" or k.startswith("ssl_")},
        )
        self._thread_pool = ThreadPoolExecutor(max_workers=4)
        return self._sync_cluster


class ClusterPubSubProxy:
    """Wraps a **sync** ``redis.cluster.RedisCluster.pubsub()`` for async use.

    ``redis-py``'s async ``RedisCluster`` lacks ``publish`` / ``pubsub``
    until version 8.0.0.  We use the sync client via a
    ``ThreadPoolExecutor`` (following the same pattern as the Confluent
    adapter) so Pub/Sub works with ``redis-py >= 7.4.0``.
    """

    __slots__ = (
        "_pool",
        "_psub",
    )

    def __init__(self, sync_cluster: Any, pool: ThreadPoolExecutor) -> None:
        self._pool = pool
        self._psub = sync_cluster.pubsub()

    async def subscribe(self, channel: str) -> None:
        await run_in_executor(self._pool, self._psub.subscribe, channel)

    async def psubscribe(self, pattern: str) -> None:
        await run_in_executor(self._pool, self._psub.psubscribe, pattern)

    async def unsubscribe(self) -> None:
        await run_in_executor(self._pool, self._psub.unsubscribe)

    async def punsubscribe(self, *patterns: str) -> None:
        await run_in_executor(self._pool, self._psub.punsubscribe, *patterns)

    async def get_message(
        self,
        ignore_subscribe_messages: bool = False,
        timeout: float | None = 0.0,
    ) -> Any:
        return await run_in_executor(
            self._pool,
            partial(self._psub.get_message, ignore_subscribe_messages, timeout),
        )

    async def aclose(self) -> None:
        await run_in_executor(self._pool, self._psub.close)
