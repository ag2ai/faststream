from typing import TYPE_CHECKING, Any, ClassVar

from typing_extensions import Unpack, override

from faststream._internal.constants import EMPTY
from faststream.exceptions import SetupError
from faststream.redis.broker import RedisBroker
from faststream.redis.configs.state import RedisSentinelConnectionState
from faststream.redis.schemas.types import SENTINEL_PARAMS

if TYPE_CHECKING:
    from faststream.redis.configs.state import ConnectionState
    from faststream.redis.schemas.types import RedisSentinelParams


class RedisSentinelBroker(RedisBroker):
    """A Redis broker backed by Redis Sentinel (high-availability with failover).

    Pass the Sentinel addresses in ``sentinels`` and the monitored group name
    in ``sentinel_master_name``. The connection pool asks Sentinel for the
    current master on reconnect. Commands in flight during failover can fail.

    Use ``sentinel_kwargs`` for connections to the Sentinel nodes. The broker
    manages its own connection pool and rejects ``connection_pool_class``.
    """

    _EXTRA_NON_CONNECTION_PARAMS: ClassVar[frozenset[str]] = SENTINEL_PARAMS

    def __init__(
        self,
        url: str = "redis://localhost:6379",
        **kwargs: Unpack["RedisSentinelParams"],
    ) -> None:
        self._init_broker(url, dict(kwargs))

    @override
    def _validate_init_params(self, kwargs: dict[str, Any]) -> None:
        if not kwargs.get("sentinels"):
            msg = "`sentinels` is required for RedisSentinelBroker."
            raise SetupError(msg)
        if not kwargs.get("sentinel_master_name"):
            msg = "`sentinel_master_name` is required for RedisSentinelBroker."
            raise SetupError(msg)
        if kwargs.get("connection_pool_class", EMPTY) is not EMPTY:
            msg = "`connection_pool_class` is not supported by RedisSentinelBroker."
            raise SetupError(msg)

    @override
    def _make_connection_state(
        self,
        connection_options: dict[str, Any],
        kwargs: dict[str, Any],
    ) -> "ConnectionState[Any]":
        return RedisSentinelConnectionState(
            connection_options,
            sentinels=list(kwargs["sentinels"]),
            master_name=kwargs["sentinel_master_name"],
            sentinel_kwargs=kwargs.get("sentinel_kwargs"),
        )
