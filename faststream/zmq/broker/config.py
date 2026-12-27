from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from faststream._internal.configs import (
    BrokerConfig,
    ConfigComposition,
    UnderlyingDriverAnnotation,
    UnderlyingDriverAnnotations,
)
from faststream._internal.producer import ProducerProto, ProducerUnset
from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import (
    Destination,
    EndpointOptions,
    TransportConfig,
    ZMQPattern,
    address_of,
)
from faststream.zmq.response import ZMQPublishCommand
from faststream.zmq.runtime import ZMQConnection, validate_pattern

if TYPE_CHECKING:
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import CustomCallable


def _context_annotations_factory() -> UnderlyingDriverAnnotations:
    import zmq.asyncio

    from faststream.zmq import annotations
    from faststream.zmq.broker.broker import ZMQBroker
    from faststream.zmq.message import ZMQMessage

    rows = (
        (zmq.asyncio.Context, "Context"),
        (zmq.asyncio.Socket, "Socket"),
        (ZMQBroker, "ZMQBroker"),
        (ZMQMessage, "ZMQMessage"),
        (ZMQConnection, "Client"),
    )
    return {
        cls: UnderlyingDriverAnnotation(
            type_hint=getattr(annotations, name),
            module="faststream.zmq.annotations",
            name=name,
        )
        for cls, name in rows
    }


@dataclass(kw_only=True)
class ZMQBrokerConfig(BrokerConfig[ProducerProto[ZMQPublishCommand]]):
    producer: ProducerProto[ZMQPublishCommand] = field(default_factory=ProducerUnset)
    default_driver_annotations: UnderlyingDriverAnnotations = field(
        default_factory=_context_annotations_factory
    )
    in_memory: bool = False
    max_requests: int = 100
    socket_options: Mapping[int, int | bytes] = field(default_factory=dict)
    routes: dict[str, TransportConfig] = field(default_factory=dict)
    _connection: "ZMQConnection | None" = field(default=None, repr=False)

    _patterns: dict[str, ZMQPattern] = field(default_factory=dict, repr=False)
    _binds: dict[tuple[str, str], bool | None] = field(default_factory=dict, repr=False)

    _defaults: dict[tuple[str, str], bool] = field(default_factory=dict, repr=False)

    _aliases: dict[str, TransportConfig] = field(init=False, repr=False)
    _addresses: dict[str, set[str]] = field(default_factory=dict, init=False, repr=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        self._aliases = self.routes.copy()
        self.reset_routes()

    def reset_routes(self) -> None:
        self.routes = self._aliases.copy()
        self._patterns.clear()
        self._binds.clear()
        self._defaults.clear()
        self._addresses.clear()
        for address, route in self.routes.items():
            self._addresses.setdefault(route.endpoint, set()).add(address)

    @contextmanager
    def registering_routes(
        self, *, temporary: bool = False
    ) -> Generator[None, None, None]:
        routes = self.routes.copy()
        patterns = self._patterns.copy()
        binds = self._binds.copy()
        defaults = self._defaults.copy()
        addresses = {key: value.copy() for key, value in self._addresses.items()}
        restore = True
        try:
            with self.connection._registering_routes(temporary=temporary):
                yield
            restore = temporary
        finally:
            if restore:
                self.routes = routes
                self._patterns = patterns
                self._binds = binds
                self._defaults = defaults
                self._addresses = addresses

    @property
    def outbound_codec(self) -> "CodecProto | None":
        return self.broker_codec

    def set_bind_default(self, endpoint: str, role: str, bind: bool | None) -> None:
        if bind is not None:
            if self._connection is not None:
                self._connection._check_open()
            key = endpoint, role
            if self._defaults.setdefault(key, bind) != bind:
                msg = f"Conflicting ZeroMQ {role} bind defaults for {endpoint!r}"
                raise SetupError(msg)

    def configure_endpoint(
        self, options: EndpointOptions, *, role: str, prefix: str = ""
    ) -> Destination:
        if self._connection is not None:
            self._connection._check_open()
        current = self.route(options.address)
        endpoint = current.endpoint
        pattern = options.pattern
        if self._connection is not None:
            self._connection._check_pattern(endpoint, pattern)
        elif role != "router":
            validate_pattern(pattern, self.socket_options)
        previous = self._patterns.get(endpoint)
        if previous is not None and previous != pattern:
            msg = f"Conflicting ZeroMQ patterns for {endpoint!r}"
            raise SetupError(msg)
        key = endpoint, role
        bind = self._binds.get(key)
        if bind is not None and options.bind is not None and bind != options.bind:
            msg = f"Conflicting ZeroMQ {role} bind settings for {endpoint!r}"
            raise SetupError(msg)

        updated = self._transport(endpoint, options, role)
        other = "subscriber" if role == "publisher" else "publisher"
        if (
            role != "router"
            and (endpoint, other) in self._binds
            and updated.publisher_bind
            and updated.subscriber_bind
        ):
            msg = f"ZeroMQ publisher and subscriber cannot both bind to {endpoint!r}"
            raise SetupError(msg)
        if updated != current:
            if self._connection is not None:
                self._connection.configure_endpoint(updated)
            for address in self._addresses[endpoint]:
                self.routes[address] = updated
        self._patterns[endpoint] = pattern
        if role != "router":
            self._binds[key] = bind if options.bind is None else options.bind
        return options.destination(prefix)

    def schema_address(self, address: str) -> str:
        if "://" in address:
            return address
        if address not in self._aliases:
            msg = f"Unknown ZeroMQ endpoint alias {address!r}. Configure endpoint_aliases first."
            raise SetupError(msg)
        return self._aliases[address].endpoint

    def schema_route(self, options: EndpointOptions, *, role: str) -> TransportConfig:
        return self._transport(self.schema_address(options.address), options, role)

    def _transport(
        self, endpoint: str, options: EndpointOptions, role: str
    ) -> TransportConfig:
        pub_sub = options.pattern == ZMQPattern.PUB_SUB

        def bind_for(side: str, default: bool) -> bool:
            if role == side and options.bind is not None:
                return options.bind
            key = endpoint, side
            bind = self._binds.get(key)
            return self._defaults.get(key, default) if bind is None else bind

        return TransportConfig(
            endpoint=endpoint,
            pattern=options.pattern,
            subscriber_bind=bind_for("subscriber", not pub_sub),
            publisher_bind=bind_for("publisher", pub_sub),
        )

    def request_route(self, destination: Destination) -> TransportConfig:
        if self._connection is not None:
            self._connection._check_open()
        address = address_of(destination)
        if (
            "://" in address
            and address not in self.routes
            and address not in self._addresses
        ):
            return TransportConfig(endpoint=address, pattern=ZMQPattern.REQ_REP)
        self.configure_endpoint(
            EndpointOptions(address=address, pattern=ZMQPattern.REQ_REP),
            role="publisher",
        )
        return self.routes[address]

    def route(self, destination: Destination) -> TransportConfig:
        address = address_of(destination)
        if address in self.routes:
            return self.routes[address]
        if "://" not in address:
            msg = f"Unknown ZeroMQ endpoint alias {address!r}. Configure endpoint_aliases first."
            raise SetupError(msg)
        aliases = self._addresses.get(address)
        route = (
            self.routes[next(iter(aliases))]
            if aliases
            else TransportConfig(endpoint=address)
        )
        if self._connection is not None:
            self._connection.add_route(address, route)
        self.routes[address] = route
        self._addresses.setdefault(route.endpoint, set()).add(address)
        return route

    @property
    def connection(self) -> "ZMQConnection":
        if self._connection is None:
            msg = "ZeroMQ broker is not connected. Call connect() first."
            raise IncorrectState(msg)
        return self._connection


class EndpointConfig:
    __slots__ = ("_config", "_local_decoding")

    def __init__(
        self, config: ConfigComposition[ZMQBrokerConfig], *, local_decoding: bool = False
    ) -> None:
        self._config = config
        self._local_decoding = local_decoding

    def __getattr__(self, name: str) -> Any:
        return getattr(self._config, name)

    @property
    def broker_parser(self) -> "CustomCallable | None":
        return next(
            (c.broker_parser for c in _scopes(self._config) if c.broker_parser), None
        )

    @property
    def broker_decoder(self) -> "CustomCallable | None":
        return None if self._local_decoding else self._decoding_scope().broker_decoder

    @property
    def broker_codec(self) -> "CodecProto | None":
        return None if self._local_decoding else self._decoding_scope().broker_codec

    @property
    def outbound_codec(self) -> "CodecProto | None":
        return next(
            (c.broker_codec for c in _scopes(self._config) if c.broker_codec), None
        )

    def _decoding_scope(self) -> BrokerConfig:
        for config in _scopes(self._config):
            if config.broker_codec or config.broker_decoder:
                return config
        return self._config.broker_config


def _scopes(config: ConfigComposition[BrokerConfig]) -> Iterator[BrokerConfig]:
    for item in reversed(config.configs):
        if isinstance(item, ConfigComposition):
            yield from _scopes(item)
        else:
            yield item
