import asyncio

import zmq.asyncio

from faststream.zmq import ZMQBroker


async def exchange() -> str:
    context = zmq.asyncio.Context()
    endpoint_aliases = {"hello": "inproc://shared"}
    receiver = ZMQBroker(endpoint_aliases=endpoint_aliases, zmq_context=context)
    sender = ZMQBroker(endpoint_aliases=endpoint_aliases, zmq_context=context)
    received: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    @receiver.subscriber("hello")
    async def handle(message: str) -> None:
        received.set_result(message)

    try:
        async with receiver, sender:
            await receiver.start()
            await sender.publish("Hi!", "hello")
            return await asyncio.wait_for(received, timeout=2)
    finally:
        await receiver.stop()
        await sender.stop()
        context.term()
