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

This object serves as a unified **FastStream** wrapper around the native broker library message (for example, [`confluent_kafka.Message`](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Message) in the case of the *Confluent* Python library). The wrapper itself carries:

* `#!python body: bytes`
* `#!python headers: dict[str, str]`
* `#!python raw_headers: dict[str, bytes | None]`
* `#!python batch_raw_headers: list[dict[str, bytes | None]]`

and its `raw_message` (the `confluent_kafka.Message`) exposes the rest through methods, including:

* `#!python headers(): Sequence[Tuple[str, bytes]]`
* `#!python key(): Optional[Union[str, bytes]]`
* `#!python offset(): int`
* `#!python partition(): int`
* `#!python timestamp(): Tuple[int, int]`
* `#!python topic(): str`
* `#!python value(): Optional[Union[str, bytes]]`

For example, if you would like to access the headers of an incoming message, you would do so like this:

```python hl_lines="1 6"
from faststream.confluent import KafkaMessage

@broker.subscriber("test")
async def base_handler(
    body: str,
    msg: KafkaMessage,
):
    print(msg.headers)
```

## Raw Message Access

In some cases, you may want to access the raw `confluent_kafka.Message` created by `confluent_kafka` library. In such cases, you can do so by:

```python hl_lines="1 6"
from faststream.confluent import KafkaMessage

@broker.subscriber("test")
async def base_handler(
    body: str,
    msg: KafkaMessage,
):
    print(msg.raw_message.headers())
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
once; use `message.raw_message.headers()` if you need duplicate entries.

For a batch, `raw_headers` contains the first message's headers and
`batch_raw_headers` contains one dictionary per message, in order. For a single
message, `batch_raw_headers` is empty. The dictionaries are snapshots: changing
them does not modify the native message.

## Message Fields Access

In most cases, you don't need all message fields; you need to know just a part of them.
You can use [Context Fields access](../getting-started/context.md#existing-fields) feature for this.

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

Import `#!python TOMBSTONE` from `#!python faststream.confluent`. Call `#!python await broker.publish(TOMBSTONE, "users", key=b"user-1")` to send a keyed record with a null Kafka value. This marks the key for removal on a compacted topic. The explicit marker requires a key. In `#!python publish_batch()`, wrap the marker in `#!python KafkaPublishMessage(TOMBSTONE, key=b"user-1")`. Without an explicit partition, each record follows the producer’s normal key-based routing.

Kafka compacts each partition separately. The default `#!python consistent_random` partitioner can send two records with the empty key `#!python b""` to different partitions. To delete a record with an empty key, send the tombstone to the original record’s partition, or use the same deterministic partitioner (such as `#!python partitioner="consistent"`) for both writes. See [librdkafka’s partitioner settings](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md#topic-configuration-properties){.external-link target="_blank"}.

Tombstone batches require per-record encoding. FastStream rejects them when the publisher is configured with a batch codec. A later enqueue or delivery failure can occur after Kafka has accepted earlier records.

In `#!python publish_batch()`, a plain `#!python None` goes through the configured codec. With the default codec, its record has a zero-byte value.

Read `#!python msg.tombstone` for a single record or the booleans in `#!python msg.batch_tombstones` in batch order. With default deserialization, the body of a tombstone is `#!python b""`. An empty Kafka value and a JSON `null` payload have their tombstone flags set to `#!python False`.

A FastAPI subscriber using the default decoder can declare an optional model with a default of `#!python None`. A single Kafka tombstone uses that default, including for embedded bodies and dependency bodies.

With the default FastAPI decoder, a batch subscriber declaring `#!python list[Model | None]` receives `#!python None` at each tombstone position. A `#!python list[bytes]` handler receives `#!python b""` at those positions.
