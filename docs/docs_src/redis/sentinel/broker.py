from faststream import FastStream, Logger
from faststream.redis import RedisSentinelBroker

broker = RedisSentinelBroker(
    sentinels=[("127.0.0.1", 26379)],
    sentinel_master_name="faststream",
    socket_timeout=2.0,
    sentinel_kwargs={"socket_timeout": 1.0},
)
app = FastStream(broker)


@broker.subscriber("orders")
async def handle(order_id: str, logger: Logger) -> None:
    logger.info("Processing %s", order_id)


@app.after_startup
async def publish_order() -> None:
    await broker.publish("order-123", "orders")
