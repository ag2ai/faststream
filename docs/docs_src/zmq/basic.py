from faststream import FastStream, Logger
from faststream.zmq import ZMQBroker

broker = ZMQBroker()
router = broker.router("inproc://test-topic")
responses = broker.router("inproc://another-topic")


@router.subscriber()
@responses.publisher()
async def handle(name: str, user_id: int) -> str:
    assert name == "John"
    assert user_id == 1
    return "Hi!"


@responses.subscriber()
async def handle_response(msg: str, logger: Logger) -> None:
    assert msg == "Hi!"
    logger.info(msg)


app = FastStream(broker)


@app.after_startup
async def send() -> None:
    await broker.publish({"name": "John", "user_id": 1}, router.endpoint)
