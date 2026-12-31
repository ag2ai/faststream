from faststream import FastStream
from faststream.rabbit import ConnectionPool, RabbitBroker

broker = RabbitBroker(connection=ConnectionPool(max_size=3))
app = FastStream(broker)


@broker.subscriber("orders")
async def process_order(order_id: str) -> str:
    return f"Processed {order_id}"
