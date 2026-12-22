---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Distributed Counters

NATS server 2.12 adds distributed counters to JetStream. Each subject of a counter stream holds one counter. The server adds each increment to the value of the counter.

Use a counter when many services must update the same number. For example, the number of page views.

## Enable Counters on a Stream

Set `allow_msg_counter=True` on the stream. The stream then accepts only counter increments.

```python
from faststream.nats import JStream

stream = JStream("views", allow_msg_counter=True)
```

You cannot change this option after the server creates the stream.

## Increment a Counter

Call `broker.increment_counter` with the subject of the counter:

```python linenums="1" hl_lines="7 17-18"
{! docs_src/nats/js/counter.py !}
```

`increment_counter` adds `1` to the counter if you do not give a value. Use a negative value to decrease the counter. The method returns the value of the counter after the increment.

The stream keeps one message for each increment. The body of the message is the new value of the counter, for example `{"val": "3"}`. A subscriber of the stream gets these messages.

## Read a Counter

Call `broker.get_counter` with the subject and the name of the stream:

```python
value = await broker.get_counter("views.home", stream="views")
```

If the counter has no value, `get_counter` raises `nats.js.errors.NotFoundError`.

## Errors

The server rejects an increment in these conditions:

- The stream does not have `allow_msg_counter=True`.
- The server version is older than 2.12.

A counter stream does not store a message that you send with `broker.publish`.

## Key Points

- The value of a counter is a Python `int` of any size.
- `TestNatsBroker` keeps the values of the counters in memory and sends each increment to the subscribers. It does not support `get_counter`.
