from urllib.parse import quote

from faststream.zmq.config import Destination, TransportConfig, ZMQPattern


def channel_label(destination: Destination) -> str:
    return (
        quote(destination, safe="") if isinstance(destination, str) else str(destination)
    )


def describe_route(
    description: str | None, route: TransportConfig, *, topic: str, publisher: bool
) -> str:
    bind = route.publisher_bind if publisher else route.subscriber_bind
    frames = "[body]"
    if route.pattern == ZMQPattern.PUB_SUB:
        label = "topic" if publisher else "topic prefix"
        frames = f"[topic, body]; {label}: {topic!r}"
    details = (
        f"ZeroMQ endpoint: {route.endpoint}; pattern: {route.pattern}; "
        f"role: {'bind' if bind else 'connect'}; frames: {frames}. "
        "Native ZeroMQ sockets cannot connect directly from a browser."
    )
    return f"{description}\n\n{details}" if description else details
