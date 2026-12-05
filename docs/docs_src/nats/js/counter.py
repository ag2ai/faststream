from faststream import FastStream, Logger
from faststream.nats import JStream, NatsBroker

broker = NatsBroker()
app = FastStream(broker)

stream = JStream("views", allow_msg_counter=True)


@broker.subscriber("views.home", stream=stream)
async def handle(msg: dict, logger: Logger):
    logger.info("Home page views: %s", msg["val"])


@app.after_startup
async def count_views():
    await broker.increment_counter("views.home")
    await broker.increment_counter("views.home", 2)
