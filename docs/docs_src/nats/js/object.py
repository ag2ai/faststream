import uuid
from io import BytesIO

from faststream import FastStream
from faststream import Logger
from faststream.nats import NatsBroker
from faststream.nats.annotations import ObjectStorage

broker = NatsBroker()
app = FastStream(broker)

BUCKET_NAME = f"example-bucket-{uuid.uuid4()}"


@broker.subscriber(BUCKET_NAME, obj_watch=True)
async def handler(
    filename: str,
    storage: ObjectStorage,
    logger: Logger,
):
    assert filename == "file.txt"
    file = await storage.get(filename)
    logger.info(file.data)


@app.after_startup
async def test_send():
    object_storage = await broker.object_storage(BUCKET_NAME)
    await object_storage.put("file.txt", BytesIO(b"File mock"))
