from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from faststream._internal.configs import (
    BrokerConfig,
    UnderlyingDriverAnnotation,
    UnderlyingDriverAnnotations,
)
from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import (
    Destination,
    EndpointOptions,
    TransportConfig,
    ZMQPattern,
    address_of,
)

if TYPE_CHECKING:
    from faststream.zmq.runtime import ZMQConnection


def _context_annotations_factory() -> UnderlyingDriverAnnotations:
    import zmq.asyncio

    from faststream.zmq import annotations
    from faststream.zmq.broker.broker import ZMQBroker
    from faststream.zmq.message import ZMQMessage
    from faststream.zmq.runtime import ZMQConnection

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
class ZMQBrokerConfig(BrokerConfig):
    default_driver_annotations: UnderlyingDriverAnnotations = field(
        default_factory=_context_annotations_factory
    )
    max_requests: int = 100
    routes: dict[str, TransportConfig] = field(default_factory=dict)
    _connection: "ZMQConnection | None" = field(default=None, repr=False)

    _patterns: dict[str, ZMQPattern] = field(default_factory=dict, repr=False)
    _binds: dict[tuple[str, str], bool] = field(default_factory=dict, repr=False)

    def configure_endpoint(
        self, options: EndpointOptions, *, role: str, prefix: str = ""
    ) -> Destination:
        current = self.route(options.address)
        endpoint = current.endpoint
        pattern = options.pattern
        previous = self._patterns.get(endpoint)
        if previous == pattern and (
            options.bind is None or self._binds.get((endpoint, role)) == options.bind
        ):
            return options.destination(prefix)
        if previous is not None and previous != pattern:
            msg = f"Conflicting ZeroMQ patterns for {endpoint!r}"
            raise SetupError(msg)
        key = endpoint, role
        if (
            options.bind is not None
            and self._binds.get(key, options.bind) != options.bind
        ):
            msg = f"Conflicting ZeroMQ {role} bind settings for {endpoint!r}"
            raise SetupError(msg)

        pub_sub = pattern == ZMQPattern.PUB_SUB
        updated = TransportConfig(
            endpoint=endpoint,
            pattern=pattern,
            subscriber_bind=(
                options.bind
                if role == "subscriber" and options.bind is not None
                else self._binds.get((endpoint, "subscriber"), not pub_sub)
            ),
            publisher_bind=(
                options.bind
                if role == "publisher" and options.bind is not None
                else self._binds.get((endpoint, "publisher"), pub_sub)
            ),
        )
        if updated != current:
            if self._connection is not None:
                self._connection.configure_endpoint(updated)
            for address, route in self.routes.items():
                if route.endpoint == endpoint:
                    self.routes[address] = updated
        self._patterns[endpoint] = pattern
        if options.bind is not None:
            self._binds[key] = options.bind
        return options.destination(prefix)

    def route(self, destination: Destination) -> TransportConfig:
        address = address_of(destination)
        if address in self.routes:
            return self.routes[address]
        if "://" not in address:
            msg = f"Unknown ZeroMQ endpoint alias {address!r}. Configure endpoint_aliases first."
            raise SetupError(msg)
        route = next(
            (r for r in self.routes.values() if r.endpoint == address), None
        ) or TransportConfig(endpoint=address)
        if self._connection is not None:
            self._connection.add_route(address, route)
        self.routes[address] = route
        return route

    @property
    def connection(self) -> "ZMQConnection":
        if self._connection is None:
            msg = "ZeroMQ broker is not connected. Call connect() first."
            raise IncorrectState(msg)
        return self._connection
