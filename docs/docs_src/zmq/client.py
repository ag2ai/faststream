from faststream.zmq import ZMQBroker


async def publish(endpoint: str = "tcp://127.0.0.1:5555") -> None:
    async with ZMQBroker(endpoint_aliases={"test-topic": endpoint}) as client:
        await client.publish({"name": "John", "user_id": 1}, "test-topic")
