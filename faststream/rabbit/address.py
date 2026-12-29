from typing import TYPE_CHECKING, TypeVar

from faststream.rabbit.schemas import RabbitQueue

if TYPE_CHECKING:
    from faststream._internal.utils.path import Address
    from faststream.rabbit.configs import RabbitBrokerConfig
    from faststream.rabbit.schemas import RabbitExchange

T = TypeVar("T")


# Functions taking the config, not methods on it: at runtime `_outer_config` is a
# `ConfigComposition` whose `__getattr__` binds a method to one level's prefix only.
def broker_queue(config: "RabbitBrokerConfig", queue: "RabbitQueue") -> "RabbitQueue":
    """Return the queue as it reaches the broker, with the Router prefix."""
    return queue.add_prefix(config.prefix)


def broker_queue_routing_key(
    config: "RabbitBrokerConfig",
    queue: "RabbitQueue",
) -> str:
    """Return the compiled queue routing key with a literal Router prefix."""
    # Routing has always treated the prefix literally, unlike queue bindings (PR #3109).
    return f"{config.prefix}{queue.routing()}"


def broker_queue_routing_template(
    config: "RabbitBrokerConfig",
    queue: "RabbitQueue",
) -> str:
    """Return the queue routing template with a literal Router prefix."""
    return f"{config.prefix}{queue.routing_template()}"


def broker_exchange(
    config: "RabbitBrokerConfig",  # ruff: ignore[unused-function-parameter]
    exchange: "RabbitExchange",
) -> "RabbitExchange":
    """Return the exchange as it reaches the broker; the Router prefix never applies."""
    return exchange


def broker_routing_key(config: "RabbitBrokerConfig", routing_address: "Address") -> str:
    """Return a Publisher's routing key as it reaches the broker, with the Router prefix."""
    routing_key = routing_address.template
    if not routing_key:
        # No key declared: the queue names the binding, and there is nothing to prefix.
        return routing_key

    return f"{config.prefix}{routing_key}"


def publish_routing_key(queue: RabbitQueue | str, routing_key: str) -> str:
    """Resolve a call's literal key or queue address without a Router prefix."""
    return routing_key or RabbitQueue.validate(queue).routing()


def publisher_routing_key(
    config: "RabbitBrokerConfig",
    routing_address: "Address",
    queue: RabbitQueue,
    *,
    queue_override: RabbitQueue | str | None = None,
    routing_key_override: str = "",
) -> str:
    """Resolve a Publisher's call overrides, then its declared key or queue."""
    if routing_key_override:
        return publish_routing_key("", routing_key_override)
    if q := RabbitQueue.validate(queue_override):
        return publish_routing_key(q, "")
    return broker_routing_key(config, routing_address) or broker_queue_routing_key(
        config, queue
    )


def publisher_routing_template(
    config: "RabbitBrokerConfig", routing_address: "Address", queue: RabbitQueue
) -> str:
    """Resolve a Publisher's declared key or queue template for the schema."""
    return broker_routing_key(config, routing_address) or broker_queue_routing_template(
        config, queue
    )


def as_declared(config: "RabbitBrokerConfig", address: T) -> T:  # ruff: ignore[unused-function-parameter]
    """Return an address as the endpoint declared it, without the Router prefix."""
    return address
