from faststream import FastStream, Logger
from faststream.zmq import PubSubRouter, ZMQBroker

router = PubSubRouter("events")
broker = ZMQBroker(
    endpoint_aliases={"events": "tcp://127.0.0.1:5557"}, routers=[router]
)


@router.subscriber("events.")
async def handle(message: str, logger: Logger) -> None:
    logger.info(message)


app = FastStream(broker)
