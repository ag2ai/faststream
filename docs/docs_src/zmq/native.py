import zmq
import zmq.asyncio

from faststream.zmq import ZMQBroker


async def native_exchange() -> bytes:
    context = zmq.asyncio.Context()
    broker = ZMQBroker(endpoint_aliases={"raw": "inproc://native"}, zmq_context=context)
    peer = context.socket(zmq.PULL)
    peer.bind("inproc://native")
    try:
        async with broker:
            client = await broker.connect()
            assert client.context is context
            await broker.publish(b"hello", "raw")
            frames = await peer.recv_multipart()
            return frames[0]
    finally:
        await broker.stop()
        peer.close(linger=0)
        context.term()
