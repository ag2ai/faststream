from faststream import FastStream, Logger
from faststream.rabbit import Channel, Connection, ConnectionPool, RabbitBroker

consumers = Connection(name="orders", heartbeat=30)
reports = ConnectionPool(max_size=4, name="reports", timeout=3, reconnect_interval=2)

broker = RabbitBroker(
    subscriber_connection=consumers,
    default_channel=Channel(prefetch_count=10),
)
app = FastStream(broker)


@broker.subscriber("orders")
@broker.publisher("reports", connection=reports)
async def request_report(order_id: str) -> str:
    return order_id


@broker.subscriber("reports")
async def generate_report(order_id: str, logger: Logger) -> None:
    logger.info("Generating report for %s", order_id)
