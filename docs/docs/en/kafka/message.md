---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Access to Message Information

As you may know, **FastStream** serializes a message body and provides you access to it through function arguments. However, there are times when you need to access additional message attributes such as offsets, headers, or other metadata.

## Message Access

You can easily access this information by referring to the message object in the [Context](../getting-started/context.md#existing-fields)

This object serves as a unified **FastStream** wrapper around the native broker library message (for example, `aiokafka.ConsumerRecord` in the case of *Kafka*). The wrapper itself carries:

* `#!python body: bytes`
* `#!python headers: dict[str, str]`
* `#!python raw_headers: dict[str, bytes | None]`
* `#!python batch_raw_headers: list[dict[str, bytes | None]]`

and its `raw_message` (the `aiokafka.ConsumerRecord`) contains the rest of the required information, including:

* `#!python checksum: int`
* `#!python headers: Sequence[Tuple[str, bytes]]`
* `#!python key: Optional[aiokafka.structs.KT]`
* `#!python offset: int`
* `#!python partition: int`
* `#!python serialized_key_size: int`
* `#!python serialized_value_size: int`
* `#!python timestamp: int`
* `#!python timestamp_type: int`
* `#!python topic: str`
* `#!python value: Optional[aiokafka.structs.VT]`

For example, if you would like to access the headers of an incoming message, you would do so like this:

```python hl_lines="1 6"
from faststream.kafka import KafkaMessage

@broker.subscriber("test")
async def base_handler(
    body: str,
    msg: KafkaMessage,
):
    print(msg.headers)
```

## Binary Headers

Publishing methods, publishers, and `KafkaResponse` accept header values of type
`str`, `bytes`, or `None`. Strings are encoded as UTF-8; bytes and null values are
sent unchanged. For example, pass `headers={"event_id": b"\x00\xff"}` to
`broker.publish()` or `broker.publish_batch()`.

Use `message.raw_headers["event_id"]` to read the original bytes. Kafka does not
record whether a header was originally a string or bytes, so `raw_headers` also
contains bytes for headers published as strings.

The existing `message.headers` remains a decoded string view: invalid UTF-8 bytes
are replaced with `�`, and null values are omitted. Empty bytes become an empty
string. `raw_headers` retains invalid bytes, empty bytes, and null values without
loss. `raw_headers` keeps the last value when a header name occurs more than
once; use the native message's header sequence if you need duplicate entries.

For a batch, `raw_headers` contains the first message's headers and
`batch_raw_headers` contains one dictionary per message, in order. For a single
message, `batch_raw_headers` is empty. The dictionaries are snapshots: changing
them does not modify the native message.

## Message Fields Access

In most cases, you don't need all message fields; you need to know just a part of them.
You can use [Context Fields access](../getting-started/context.md#access-by-name) feature for this.

For example, you can get access to the `headers` like this:

```python hl_lines="6"
from faststream import Context

@broker.subscriber("test")
async def base_handler(
    body: str,
    headers: str = Context("message.headers"),
):
    print(headers)
```

{! includes/message/headers.md !}


## Publishing a tombstone

Import `#!python TOMBSTONE` from `#!python faststream.kafka`. Call `#!python await broker.publish(TOMBSTONE, "users", key=b"user-1")` to send a keyed record with a null Kafka value. This marks the key for removal on a compacted topic. The explicit marker requires a key. In `#!python publish_batch()`, wrap the marker in `#!python KafkaPublishMessage(TOMBSTONE, key=b"user-1")`. Without an explicit partition, each record follows the producer’s normal key-based routing. Tombstone batches require per-record encoding. FastStream rejects them when the publisher is configured with a batch codec. A later enqueue or delivery failure can occur after Kafka has accepted earlier records.

In `#!python publish_batch()`, a plain `#!python None` goes through the configured codec. With the default codec, its record has a zero-byte value.

Read `#!python msg.tombstone` for a single record or the booleans in `#!python msg.batch_tombstones` in batch order. With default deserialization, the body of a tombstone is `#!python b""`. An empty Kafka value and a JSON `null` payload have their tombstone flags set to `#!python False`.

A FastAPI subscriber using the default decoder can declare an optional model with a default of `#!python None`. A single Kafka tombstone uses that default, including for embedded bodies and dependency bodies.

With the default FastAPI decoder, a batch subscriber declaring `#!python list[Model | None]` receives `#!python None` at each tombstone position. A `#!python list[bytes]` handler receives `#!python b""` at those positions.

An acknowledged tombstone batch returns the partition and offset of the first input record. Without an explicit partition, FastStream waits for every send to succeed and returns aiokafka’s metadata for the first send. With an explicit partition, aiokafka returns native batch metadata. Its timestamp can be `#!python -1` even when you set `#!python timestamp_ms`.

With `#!python no_confirm=True`, both `#!python broker.publish_batch()` and `#!python publisher.publish()` on a batch publisher return a future that resolves to the same result as a confirmed call.
