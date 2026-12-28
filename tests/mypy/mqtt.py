from typing_extensions import assert_type

from faststream.mqtt import (
    ConnectionInfo,
    MQTTBroker,
    MQTTRouter,
    QoS,
    TestMQTTBroker,
    UnsubscribeResult,
    Will,
    WillProperties,
)
from faststream.mqtt.call_wrapper import MqttHandlerCallWrapper
from faststream.mqtt.fastapi import MQTTRouter as FastAPIRouter
from faststream.mqtt.message import MQTTMessage


async def on_connection_recovery_failed() -> None:
    pass


MQTTBroker("mqtts://localhost")
MQTTBroker(url="mqtt://localhost:1884")
MQTTBroker(host="localhost", port=1884)
MQTTBroker(
    version="5.0",
    will=Will(
        topic="status/service",
        payload=b"offline",
        qos=QoS.AT_LEAST_ONCE,
        retain=True,
        properties=WillProperties(content_type="text/plain"),
    ),
    on_connection_recovery_failed=on_connection_recovery_failed,
    session_replay_buffer_size=5000,
    session_replay_timeout=60.0,
    receive_maximum=10,
    maximum_packet_size=4096,
    user_properties=[("role", "worker"), ("role", "reader")],
    request_response_information=True,
    request_problem_information=False,
)


async def check_multiple_test_brokers() -> None:
    async with TestMQTTBroker(MQTTBroker()) as br1:
        await br1.publish(None, "test")

    async with TestMQTTBroker(
        MQTTBroker(),
        MQTTBroker(),
    ) as (br1, br2):
        await br1.publish(None, "test")
        await br2.publish(None, "test")


async def check_subscriber_message_type(broker: MQTTBroker | MQTTRouter) -> None:
    subscriber = broker.subscriber("test")

    message = await subscriber.get_one()
    assert_type(message, MQTTMessage | None)

    async for msg in subscriber:
        assert_type(msg, MQTTMessage)


def check_subscriber_instance_type(broker: MQTTBroker | MQTTRouter) -> None:
    sub = broker.subscriber("test")
    assert_type(sub.last_unsubscribe_result, UnsubscribeResult | None)


def check_connection_info(broker: MQTTBroker) -> None:
    assert_type(broker.connection_info, ConnectionInfo)


async def check_call_assertions_take_the_mqtt_fields(
    broker: MQTTBroker | MQTTRouter,
) -> None:
    subscriber = broker.subscriber("test")

    @subscriber()
    def decorated(value: int, /) -> str:
        return str(value)

    assert_type(decorated, MqttHandlerCallWrapper[[int], str])

    # A sync handler: mypy and pyright spell an `async def`'s return type differently
    @broker.subscriber("test")
    def handle() -> None: ...

    assert_type(handle, MqttHandlerCallWrapper[[], None])
    await handle.assert_called_once_with(
        None,
        topic="test",
        qos=QoS.AT_MOST_ONCE,
        retain=False,
    )
    await handle.assert_called_with(topic="test")
    await handle.assert_any_call(qos=QoS.AT_MOST_ONCE, retain=False)

    # The publisher's methods take the three fields, which only the MQTT mixin gives them
    publisher = broker.publisher("test")

    @publisher
    def published() -> None: ...

    assert_type(published, MqttHandlerCallWrapper[[], None])
    await publisher.assert_called_once_with(
        None,
        topic="test",
        qos=QoS.AT_MOST_ONCE,
        retain=False,
    )
    await publisher.assert_called_with(topic="test")
    await publisher.assert_any_call(qos=QoS.AT_MOST_ONCE, retain=False)


MQTTBroker(routers=[MQTTRouter()])
MQTTBroker().include_router(MQTTRouter())
MQTTBroker().include_routers(MQTTRouter())

MQTTRouter(routers=[MQTTRouter()])
MQTTRouter().include_router(MQTTRouter())
MQTTRouter().include_routers(MQTTRouter())

assert_type(FastAPIRouter().broker, MQTTBroker)
FastAPIRouter(
    receive_maximum=10,
    maximum_packet_size=4096,
    user_properties=[("role", "worker")],
    request_response_information=True,
    request_problem_information=False,
).include_router(MQTTRouter())
