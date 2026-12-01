import json
import uuid

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

BOOTSTRAP_SERVERS = "localhost:9092"


async def prefill_topic(n: int) -> str:
    topic = f"bench-{n}-{uuid.uuid4().hex[:8]}"

    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    await admin.start()
    try:
        await admin.create_topics([
            NewTopic(name=topic, num_partitions=1, replication_factor=1)
        ])
    finally:
        await admin.close()

    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)
    await producer.start()
    try:
        for i in range(n):
            message = {
                "name": f"user_{i % 10000 + 1}",
                "age": 39,
                "fullname": "LongString" * 8,
                "children": [
                    {"name": "Mike", "age": 8, "fullname": "LongString" * 8}
                ],
            }
            await producer.send(topic, json.dumps(message).encode(), key=str(i).encode())
        await producer.flush()

        consumer = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS)
        await consumer.start()
        try:
            tp = TopicPartition(topic, 0)
            end = await consumer.end_offsets([tp])
        finally:
            await consumer.stop()
        if end[tp] != n:
            msg = f"prefill mismatch: wrote {n}, end offset {end[tp]}"
            raise RuntimeError(msg)
    finally:
        await producer.stop()

    return topic


async def delete_topic(topic: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    await admin.start()
    try:
        await admin.delete_topics([topic])
    finally:
        await admin.close()
