"""Every broker must be accepted where the base ``BrokerUsecase`` is annotated.

Integrations (dishka, custom middleware, app wrappers) type their entry points
as ``BrokerUsecase[Any, Any]``. The third type parameter defaults to
``BrokerConfig``, so it must be covariant: each broker binds it to its own
config subclass, and an invariant parameter would reject every concrete broker.
"""

from typing import Any, TypeVar

from typing_extensions import assert_type

from faststream._internal.broker import BrokerUsecase
from faststream._internal.configs import BrokerConfig
from faststream._internal.endpoint.usecase import Endpoint
from faststream.confluent import KafkaBroker as ConfluentBroker
from faststream.confluent.publisher.producer import AsyncConfluentFastProducer
from faststream.kafka import KafkaBroker, KafkaRouter
from faststream.kafka.configs import KafkaBrokerConfig
from faststream.kafka.publisher.producer import AioKafkaFastProducer
from faststream.mqtt import MQTTBroker
from faststream.mqtt.publisher.producer import ZmqttBaseProducer
from faststream.nats import NatsBroker
from faststream.nats.publisher.producer import NatsFastProducer
from faststream.rabbit import RabbitBroker
from faststream.rabbit.publisher.producer import AioPikaFastProducer
from faststream.redis import RedisBroker, RedisRouter
from faststream.redis.configs import RedisBrokerConfig
from faststream.redis.publisher.producer import (
    RedisClusterFastProducer,
    RedisFastProducer,
)


def setup_integration(broker: BrokerUsecase[Any, Any] | None = None) -> None: ...


def setup_any_integration(broker: BrokerUsecase[Any, Any, Any]) -> None: ...


def check_brokers_are_base_usecases() -> None:
    setup_integration(RabbitBroker())
    setup_integration(KafkaBroker())
    setup_integration(ConfluentBroker())
    setup_integration(NatsBroker())
    setup_integration(RedisBroker())
    setup_integration(MQTTBroker())

    setup_any_integration(RabbitBroker())
    setup_any_integration(KafkaBroker())
    setup_any_integration(ConfluentBroker())
    setup_any_integration(NatsBroker())
    setup_any_integration(RedisBroker())
    setup_any_integration(MQTTBroker())


def check_broker_producer_types() -> None:
    assert_type(KafkaBroker().config.producer, AioKafkaFastProducer)
    assert_type(ConfluentBroker().config.producer, AsyncConfluentFastProducer)
    assert_type(MQTTBroker().config.producer, ZmqttBaseProducer)
    assert_type(NatsBroker().config.producer, NatsFastProducer)
    assert_type(RabbitBroker().config.producer, AioPikaFastProducer)
    assert_type(
        RedisBroker().config.producer, RedisFastProducer | RedisClusterFastProducer
    )


ConfigT = TypeVar("ConfigT", bound=BrokerConfig[Any])


def as_endpoint(endpoint: Endpoint[ConfigT]) -> Endpoint[ConfigT]:
    return endpoint


def check_router_endpoint_config() -> None:
    router = KafkaRouter()
    sub = router.subscriber("input")
    pub = router.publisher("output")
    broker = KafkaBroker(routers=[router])

    assert_type(router.config.producer, AioKafkaFastProducer)
    assert_type(sub.specification.config.title_, str | None)
    assert_type(pub.specification.config.title_, str | None)
    assert_type(as_endpoint(sub), Endpoint[KafkaBrokerConfig])
    assert_type(as_endpoint(pub), Endpoint[KafkaBrokerConfig])
    assert_type(as_endpoint(router.subscribers[0]), Endpoint[KafkaBrokerConfig])
    assert_type(as_endpoint(router.publishers[0]), Endpoint[KafkaBrokerConfig])
    assert_type(as_endpoint(broker.subscribers[0]), Endpoint[KafkaBrokerConfig])
    assert_type(as_endpoint(broker.publishers[0]), Endpoint[KafkaBrokerConfig])


def check_redis_router_endpoint_config() -> None:
    router = RedisRouter()
    router.subscriber("input")
    router.publisher("output")
    broker = RedisBroker(routers=[router])

    assert_type(as_endpoint(router.subscribers[0]), Endpoint[RedisBrokerConfig])
    assert_type(as_endpoint(router.publishers[0]), Endpoint[RedisBrokerConfig])
    assert_type(as_endpoint(broker.subscribers[0]), Endpoint[RedisBrokerConfig])
    assert_type(as_endpoint(broker.publishers[0]), Endpoint[RedisBrokerConfig])
