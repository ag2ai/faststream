from faststream.zmq.config import TransportConfig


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
