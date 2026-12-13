from urllib.parse import quote

from faststream.zmq.config import Destination, TransportConfig


def channel_label(destination: Destination) -> str:
    return (
        quote(destination, safe="") if isinstance(destination, str) else str(destination)
    )


def describe_route(
    description: str | None, route: TransportConfig, *, publisher: bool
) -> str:
    bind = route.publisher_bind if publisher else route.subscriber_bind
    details = (
        f"ZeroMQ endpoint: {route.endpoint}; pattern: {route.pattern}; "
        f"role: {'bind' if bind else 'connect'}. "
        "Native ZeroMQ sockets cannot connect directly from a browser."
    )
    return f"{description}\n\n{details}" if description else details
