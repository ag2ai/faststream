---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# RPC over RabbitMQ

## Sending a request

Use `await broker.request()` or `await publisher.request()` to send a message and wait for a `RabbitMessage` reply. FastStream uses RabbitMQ's [Direct Reply-To](https://www.rabbitmq.com/docs/direct-reply-to){.external-link target="_blank"}, so you don't need to declare a reply queue.

```python linenums="1" hl_lines="3"
from faststream.rabbit import RabbitMessage

msg: RabbitMessage = await broker.request("Hello, RabbitMQ!", queue="test", timeout=5)
```

## Concurrent requests

RabbitMQ allows one Direct Reply-To consumer per channel. FastStream uses a separate RPC channel for each connection and `Channel` instance so that a failed reply consumer cannot interrupt regular subscribers. RabbitMQ assigns the RPC channel number automatically, even if you set `channel_number`. FastStream reuses this channel to publish requests and receive replies. Requests sharing a channel run one at a time, even if you start them together with `asyncio.gather()`.

To run requests concurrently on one connection, pass a different `Channel` instance as the `channel` argument to each request. You can also set `publisher_connection=ConnectionPool(max_size=2)` on the broker to let two requests borrow separate connections. Each request holds its connection until FastStream cancels the reply consumer.

If you use a [broker-wide pool](./connection.md#using-a-pool-for-the-whole-broker){.internal-link}, subscribers also use connections from it. In this example, the `orders` subscriber holds one connection. The same broker can run two requests concurrently when the other two connections are free.

```python linenums="1" hl_lines="4 8"
{!> docs_src/rabbit/connection/default_pool.py !}
```

`ConnectionPool()` is equivalent to `ConnectionPool(max_size=None)`. The pool reuses idle connections and opens new ones on demand without a size limit. Each active subscriber using that pool holds its own connection.

## Timeouts and nested requests

By default, `request()` has no timeout. Set `timeout` in seconds to raise `TimeoutError` if the reply takes too long. On the primary connection's default channel, the timer starts after FastStream acquires the channel's RPC lock and starts the reply consumer. With a pool, dedicated connection, external provider or explicit channel, the timeout also covers waiting for the connection and channel and setting up the consumer.

!!! warning
    If a handler calls `request()` on the same broker, the outer request can hold the channel or the last pooled connection that the inner request needs. Both calls can then wait indefinitely. Give the inner request a separate channel on a shared connection or a separate pool. A different channel alone won't help if every connection in the pool is busy.

## Reply-To

To process replies in a separate subscriber, declare a queue for them and pass its name to `publish()` as `reply_to`. FastStream sends the handler's return value to that queue.

```python linenums="1" hl_lines="1 8"
@broker.subscriber("response-queue")
async def consume_responses(msg):
    ...

await broker.publish(
    "Hello, RabbitMQ!",
    queue="test",
    reply_to="response-queue",
)
```

## Creating an RPC subscriber

To handle an RPC request, you need to create a subscriber that processes the incoming message and returns a response.
The subscriber should be decorated with `#!python @broker.subscriber` and return either a raw value or a `Response` object.

Below is an example of a simple RPC subscriber that processes a message and returns a response.

```python linenums="1" hl_lines="7"
from faststream.rabbit import RabbitBroker

broker = RabbitBroker()

@broker.subscriber("test")
async def handle(msg):
    return f"Received: {msg}"
```

When the client sends a request like this:

```python linenums="1" hl_lines="3"
from faststream.rabbit import RabbitMessage

msg: RabbitMessage = await broker.request("Hello, RabbitMQ!", queue="test")
assert msg.body == b"Received: Hello, RabbitMQ!"
```

The subscriber processes the request and sends back the response, which is received by the client.

!!! tip
    You can use the `no_reply=True` flag in the `#!python @broker.subscriber` decorator to suppress automatic RPC and `reply_to` responses.
    This is useful when you want the subscriber to process the message without sending a response back to the client.

## Using the Response class

The `Response` class allows you to attach metadata, such as headers, to the response message.
This is useful for adding context or tracking information to your responses.

Below is an example of how to use the `Response` class in an RPC subscriber.

```python linenums="1" hl_lines="1 8-12"
from faststream import Response
from faststream.rabbit import RabbitBroker

broker = RabbitBroker()

@broker.subscriber("test")
async def handle(msg):
    return Response(
        body=f"Processed: {msg}",
        headers={"x-token": "some-token"},
        correlation_id="some-correlation-id",
    )
```

When the client sends a request:

```python linenums="1" hl_lines="4-6"
from faststream.rabbit import RabbitMessage

msg: RabbitMessage = await broker.request("Hello, RabbitMQ!", queue="test")
assert msg.body == b"Processed: Hello, RabbitMQ!"
assert msg.headers == {"x-token": "some-token"}
assert msg.correlation_id == "some-correlation-id"
```

## Using the RabbitResponse class

For RabbitMQ-specific use cases, you can use the `RabbitResponse` class instead of the generic `Response` class.

The `RabbitResponse` class extends `Response` and adds support for RabbitMQ-specific message properties, such as `message_id`, `priority`, `expiration`, and more.

This is particularly useful when you need fine-grained control over the message properties in a RabbitMQ context.

Below is an example of how to use the `RabbitResponse` class in an RPC subscriber.

```python linenums="1" hl_lines="1 7-14"
from faststream.rabbit import RabbitBroker, RabbitResponse

broker = RabbitBroker()

@broker.subscriber("test")
async def handle(msg):
    return RabbitResponse(
        body=f"Processed: {msg}",
        headers={"x-token": "some-token"},
        correlation_id="some-correlation-id",
        message_id="unique-message-id",
        priority=1,
        mandatory=True,
    )
```
