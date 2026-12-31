import asyncio

from aio_pika import connect_robust
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from faststream.rabbit import ConnectionProvider, RabbitBroker

broker = RabbitBroker()


async def send_report(order_id: str, provider: ConnectionProvider) -> None:
    await broker.publish(order_id, "reports", connection=provider, timeout=5)


async def main() -> None:
    pool = Pool[AbstractRobustConnection](connect_robust, max_size=2)
    async with pool, broker:
        await asyncio.gather(send_report("A", pool), send_report("B", pool))


if __name__ == "__main__":
    asyncio.run(main())
