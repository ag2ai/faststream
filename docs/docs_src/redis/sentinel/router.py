from fastapi import FastAPI

from faststream.redis.fastapi import Logger, RedisSentinelRouter

router = RedisSentinelRouter(
    sentinels=[("127.0.0.1", 26379)],
    sentinel_master_name="faststream",
)


@router.subscriber("orders")
async def handle(order_id: str, logger: Logger) -> None:
    logger.info("Processing %s", order_id)


app = FastAPI()
app.include_router(router)
