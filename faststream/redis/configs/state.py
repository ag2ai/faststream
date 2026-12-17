from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any, Generic, TypeVar

from redis.asyncio.client import Redis
from redis.asyncio.cluster import RedisCluster
from redis.asyncio.connection import ConnectionPool
from redis.asyncio.sentinel import Sentinel
from redis.cluster import (
    ClusterNode,
    RedisCluster as SyncRC,
)

from faststream.__about__ import __version__
from faststream._internal.utils.functions import run_in_executor
from faststream.exceptions import IncorrectState
from faststream.redis._compat import REDIS_V720

if REDIS_V720:
    from redis.driver_info import DriverInfo


ClientT = TypeVar("ClientT")


def _get_driver_info() -> dict[str, Any]:
    if REDIS_V720:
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


class ConnectionState(ABC, Generic[ClientT]):
    """Base connection state."""

    __slots__ = (
        "_client",
        "_connected",
        "_options",
        "_sync_cluster",
        "_thread_pool",
    )

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self._options = options or {}

        self._connected = False
        self._client: ClientT | None = None
        self._sync_cluster: Any = None
        self._thread_pool: Any = None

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

    async def disconnect(self) -> None:
        if self._client:
            await self._client.aclose()  # type: ignore[attr-defined]

        self._client = None
        self._connected = False


class RedisConnectionState(ConnectionState["Redis[bytes]"]):
    __slots__ = ()

    async def connect(self) -> "Redis[bytes]":
        connection_kwargs = self._options | _get_driver_info()
        pool_class = connection_kwargs.pop("connection_pool_class", ConnectionPool)

        pool = pool_class(**connection_kwargs)
        client: Redis[bytes] = Redis.from_pool(pool)  # type: ignore[attr-defined]

        self._client = client
        self._connected = True

        return client


class RedisSentinelConnectionState(RedisConnectionState):
    """Builds the client via ``Sentinel.master_for`` for HA / failover.

    The underlying ``SentinelConnectionPool`` re-discovers the current master
    on every reconnect, so publishers and stream consumers fail over for free
    (both go through ``connection.client``).
    """

    __slots__ = (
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

        manager = Sentinel(
            self._sentinels,
            sentinel_kwargs=dict(self._sentinel_kwargs)
            if self._sentinel_kwargs is not None
            else None,
            **connection_kwargs,
        )
        client: Redis[bytes] = manager.master_for(self._master_name)

        self._client = client
        self._connected = True

        return client


class RedisClusterConnectionState(ConnectionState["RedisCluster[bytes]"]):
    """Manages a Redis Cluster connection lifecycle.

    Uses an **async** ``RedisCluster`` for List/Stream/KV commands and a
    **sync** ``redis.cluster.RedisCluster`` (wrapped via
    ``run_in_executor``) for Pub/Sub — the async client doesn't expose
    ``publish`` / ``pubsub`` until ``redis-py >= 8.0.0``.
    """

    __slots__ = ()

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self._options = options or {}

        self._connected = False
        self._client: RedisCluster[bytes] | None = None
        self._sync_cluster: Any = None
        self._thread_pool: ThreadPoolExecutor | None = None

    @property
    def client(self) -> "RedisCluster[bytes]":
        if not self._client:
            msg = "Connection is not available yet. Please, connect the broker first."
            raise IncorrectState(msg)
        return self._client

    def __bool__(self) -> bool:
        return self._connected

    async def connect(self) -> "RedisCluster[bytes]":
        if self._connected:
            return self._client  # type: ignore[return-value]

        connection_kwargs = {k: v for k, v in self._options.items() if v is not None}
        connection_kwargs |= _get_driver_info()

        client: RedisCluster[bytes] = RedisCluster(**connection_kwargs)
        self._client = client
        self._connected = True
        return client

    async def disconnect(self) -> None:
        if self._thread_pool is not None:
            self._thread_pool.shutdown(wait=False)
            self._thread_pool = None
            self._sync_cluster = None
        if self._client:
            await self._client.aclose()  # type: ignore[attr-defined]
        self._client = None
        self._connected = False

    async def sync_publish(self, channel: str, body: bytes) -> int:
        sync = self._get_sync_cluster()
        return await run_in_executor(self._thread_pool, sync.publish, channel, body)

    def pubsub(self) -> "_SyncPubSubProxy":
        if self._thread_pool is not None:
            pool = self._thread_pool
        elif self._client is not None:
            # Test mode: store the pool so disconnect() cleans it up
            pool = self._thread_pool = ThreadPoolExecutor(max_workers=1)
        else:
            msg = "Pub/Sub proxy is not available"
            raise IncorrectState(msg)

        sync = self._get_sync_cluster()
        return _SyncPubSubProxy(sync, pool)

    def _get_sync_cluster(self) -> Any:
        if self._sync_cluster is not None:
            return self._sync_cluster

        # Test mode: _client set by _fake_connect, _connected stays False
        if not self._connected and self._client is not None:
            return self._client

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
            ssl=raw.get("ssl", False),
            socket_timeout=raw.get("socket_timeout"),
            socket_connect_timeout=raw.get("socket_connect_timeout"),
        )
        self._thread_pool = ThreadPoolExecutor(max_workers=4)
        return self._sync_cluster


class _SyncPubSubProxy:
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
