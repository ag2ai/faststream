from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from urllib.parse import quote

from faststream.exceptions import FeatureNotSupportedException, SetupError


class ZMQPattern(str, Enum):
    PUSH_PULL = "push_pull"
    PUB_SUB = "pub_sub"
    REQ_REP = "req_rep"

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, kw_only=True, slots=True)
class TransportConfig:
    endpoint: str
    pattern: ZMQPattern = ZMQPattern.PUSH_PULL
    subscriber_bind: bool = True
    publisher_bind: bool = False

    def validate_request(self) -> None:
        if self.pattern != ZMQPattern.REQ_REP or self.publisher_bind:
            msg = "request() requires req_rep with publisher_bind=False"
            raise FeatureNotSupportedException(msg)

    def __post_init__(self) -> None:
        if not self.endpoint.startswith(("tcp://", "inproc://", "ipc://")):
            msg = "ZeroMQ endpoint must use tcp://, inproc:// or ipc://"
            raise SetupError(msg)


@dataclass(frozen=True, slots=True)
class RouteKey:
    address: str
    topic: str

    def __str__(self) -> str:
        return f"{quote(self.address, safe='')}:{quote(self.topic, safe='')}"


Destination = str | RouteKey


def message_topic(destination: Destination) -> str:
    return destination.topic if isinstance(destination, RouteKey) else destination


def address_of(destination: Destination) -> str:
    return destination.address if isinstance(destination, RouteKey) else destination


def resolve_aliases(endpoint_aliases: Mapping[str, str]) -> dict[str, TransportConfig]:
    if any(not alias or "://" in alias for alias in endpoint_aliases):
        msg = "ZeroMQ endpoint aliases must be nonempty names without ://"
        raise SetupError(msg)
    return {
        alias: TransportConfig(endpoint=endpoint)
        for alias, endpoint in endpoint_aliases.items()
    }


@dataclass(frozen=True, kw_only=True, slots=True)
class EndpointOptions:
    address: str
    pattern: ZMQPattern = ZMQPattern.PUSH_PULL
    topic: str | None = None
    bind: bool | None = None

    def __post_init__(self) -> None:
        if self.topic is not None and self.pattern != ZMQPattern.PUB_SUB:
            msg = "Only PUB/SUB supports a topic"
            raise SetupError(msg)

    def destination(self, prefix: str = "") -> Destination:
        if self.pattern == ZMQPattern.PUB_SUB:
            return RouteKey(self.address, prefix + (self.topic or ""))
        return self.address
