---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# RabbitMQ Connection

`RabbitBroker` accepts the connection settings either as a single **AMQP URL** or as separate keyword arguments. You can mix both: explicit keyword arguments override the matching part of the URL.

## Connection URL

The first positional argument is the URL. It defaults to `#!python "amqp://guest:guest@localhost:5672/"`, so a broker created without arguments connects to a local RabbitMQ with the default credentials.

```python linenums="1" hl_lines="3"
{! docs_src/rabbit/connection/url.py !}
```

The URL carries the login, the password, the host, the port and the virtual host. Query parameters are passed to **aio-pika** as-is, so `#!python "amqp://localhost/?heartbeat=30"` sets the heartbeat interval.

An `amqps://` scheme enables TLS and switches the default port to `5671`. See [Security Configuration](./security.md){.internal-link} for the certificate setup.

## Keyword Arguments

If the settings come from different places (environment variables, a secrets manager, a config object), pass them separately instead:

```python linenums="1" hl_lines="5-8"
{! docs_src/rabbit/connection/params.py !}
```

| Argument      | Overrides in URL | Notes                                                         |
| ------------- | ---------------- | ------------------------------------------------------------- |
| `host`        | host             |                                                               |
| `port`        | port             | Defaults to `5672`, or `5671` when TLS is enabled.            |
| `virtualhost` | path             | See below.                                                    |
| `security`    | user, password   | `SASLPlaintext` for a login and password, `BaseSecurity` for TLS. |
| `ssl_options` | -                | Extra TLS options passed to **aio-pika**.                     |
| `timeout` | - | Time limit in seconds for establishing a connection. |
| `fail_fast` | `fail_fast` | Raise on the first connection failure. Defaults to `True`. |
| `reconnect_interval` | `reconnect_interval` | Seconds between reconnection attempts. Defaults to 5. |

Credentials are not separate arguments: put them into the URL or use a [security object](./security.md){.internal-link}.

## Virtual Host

The virtual host is the path part of the URL. `#!python "amqp://localhost:5672/my_vhost"` connects to `my_vhost`, and a trailing slash (or no path at all) means the default `/` virtual host.

The `virtualhost` argument sets the same thing and wins over the URL path, so `#!python RabbitBroker("amqp://localhost/from_url", virtualhost="from_arg")` connects to `from_arg`.

!!! warning "One connection, one virtual host"
    All connections managed by a `RabbitBroker` use the same virtual host. To work with several virtual hosts, create a broker per virtual host and pass all of them to the application.

    ```python linenums="1" hl_lines="4-5 7"
    {!> docs_src/rabbit/connection/multiple_vhosts.py !}
    ```

    Each broker keeps its own subscribers and publishers. The [Multiple Brokers](../getting-started/multiple_brokers.md){.internal-link} page covers how such an application starts, stops and is tested.

## `connect()` and `start()`

Which one to call depends on what the broker is for:

* You only **publish**, send [RPC requests](./rpc.md){.internal-link} or [declare queues manually](./declare.md){.internal-link}: call `#!python await broker.connect()`, or use the broker as an async context manager (`#!python async with broker:`), which connects on enter and stops on exit. No subscriber consumes and nothing is declared on the server.
* You run a full application with subscribers: don't call anything. `FastStream` calls `#!python broker.start()` on startup, which connects, declares every queue your subscribers use and every exchange your subscribers and publishers refer to, and starts consuming.

Calling `connect()` on a broker that is already connected does nothing, so an extra `#!python await broker.connect()` inside an application is harmless. Don't wrap an application's broker in `#!python async with broker:` though: the block stops the broker on exit.

## Sharing and pooling connections

By default, publishers and subscribers share the broker's primary connection. Several coroutines can publish concurrently over that connection. For separate [prefetch limits](./prefetch.md){.internal-link}, use separate channels on the same connection.

Use `Connection()` to isolate traffic on a dedicated connection. Reuse the same instance wherever you want to share that connection within a broker. For a group of publishers that need an exclusive connection per operation, share a `ConnectionPool(max_size=...)` instead.

In this example, both subscribers share a dedicated connection. The publisher sending messages to `reports` can use up to four additional connections. A direct call to `broker.publish("order-1", "orders")` still uses the primary connection.

```python linenums="1" hl_lines="4-5 8-9 15"
{!> docs_src/rabbit/connection/pooling.py !}
```

Both `Connection` and `ConnectionPool` accept the following settings. A pool applies them to every connection it opens.

| Setting | Effect |
| --- | --- |
| `name` | Connection name shown in RabbitMQ Management. |
| `heartbeat` | Requested heartbeat interval in seconds. |
| `timeout` | Connection establishment timeout in seconds. Pass `None` to remove the broker's timeout. |
| `reconnect_interval` | Delay in seconds between reconnection attempts. |
| `fail_fast` | Set to `False` to keep retrying if the initial connection fails. |

Omitted settings inherit the broker's configuration. For example, `Connection(reconnect_interval=2)` takes precedence over `RabbitBroker(reconnect_interval=5)`, which in turn overrides `reconnect_interval` in the AMQP URL. A connection timeout is independent of the timeout you pass to `publish()` or `request()`.

The pool opens connections on demand. Sequential publishes can all use one connection. When all four connections are busy, the next publish waits for one to become available. With `max_size=1`, operations using that pool run one at a time.

Use `ConnectionPool(max_size=None)` or `ConnectionPool()` for an unlimited pool. The pool reuses idle connections and opens another connection whenever all existing ones are busy. Peak concurrency can therefore determine how many connections stay open until shutdown.

### Using a pool for the whole broker

Set `connection=ConnectionPool(max_size=3)` on `RabbitBroker` to run without a separate primary connection. The same option is available on the FastAPI RabbitMQ router. In this example, the subscriber reserves one connection until it stops. The other two slots are available for requests, publishes, declarations and health checks.

```python linenums="1" hl_lines="4"
{!> docs_src/rabbit/connection/default_pool.py !}
```

With a broker-wide pool, `await broker.connect()` returns the managed `aio_pika.pool.Pool`. Use `async with pool.acquire() as connection` for direct driver access. FastStream returns a slot as soon as `declare_queue()` or `declare_exchange()` completes. The returned driver object still refers to its original channel. Acquire a connection yourself when multiple driver calls need exclusive access.

### Sharing a pool among subscribers

Use `RabbitBroker(subscriber_connection=ConnectionPool(max_size=2))` to distribute subscribers across two connections while keeping the primary connection available for publishing and health checks. FastStream assigns connections in round-robin order when subscribers start. With five subscribers, the first, third and fifth share one connection. The second and fourth share the other. Each subscriber stays on its assigned connection until it stops.

Round-robin applies to bounded pools, including a broker-wide pool. With `max_size=None`, each active subscriber holds its own connection. A connection returns to the pool when its last subscriber stops. If subscribers hold every connection, publishes and requests using that pool wait for a free connection, and `ping()` can time out even when RabbitMQ is healthy. Use a separate subscriber pool if you need to keep capacity available for these operations.

### Choosing a connection

* Set `publisher_connection` and `subscriber_connection` on `RabbitBroker` to choose defaults. A `RabbitRouter` can override either default for its endpoints.
* Set `connection` on a publisher or subscriber to override the inherited default. Subscribers accept `Connection` and `ConnectionPool`. Reuse the same pool instance across subscribers to share the round-robin sequence.
* Pass `connection` or `channel` to `publish()` or `request()` to override either setting for one call. Reuse the configuration objects across calls so the broker can reuse the resources.

Omitting an argument inherits the configured value. FastStream uses the `EMPTY` sentinel internally to distinguish omission from an explicit `None`. For example, if a publisher uses a pool and a custom channel, `publisher.publish(message, connection=None)` uses the broker-wide pool or primary connection with the publisher's channel settings. Pass `channel=None` as well to use the broker's `default_channel` settings.

### Timeouts and replies

A publish holds its connection through publisher confirmation when confirms are enabled. An [RPC request](./rpc.md){.internal-link} also holds it while waiting for the reply, since RabbitMQ Direct Reply-To uses the same channel for both steps. Automatic replies use the primary connection by default. With a broker-wide pool or a subscriber pool, they use the subscriber’s channel so a reply never has to wait for a free slot.

RabbitMQ allows only one Direct Reply-To consumer per channel. Requests that share a channel wait for each other. To run concurrent requests, choose different channels on one connection or use a FastStream `ConnectionPool`. Each pooled request holds its own connection until it stops consuming replies. FastStream keeps the per-channel lock for application-owned pools and providers because they can return the same connection to several callers.

When a publish or request uses a dedicated connection, a pool, a custom provider or a custom channel, `timeout` includes the time spent acquiring the connection and declaring resources. An RPC request on the primary connection with the default channel starts its timeout after acquiring the channel's RPC lock and setting up the reply consumer.

### Connection lifetime

FastStream closes connections and pools it creates when the broker stops. Without a broker-wide pool, `broker.connect()` returns the primary connection and `broker.ping()` checks only that connection. The `Connection` and `Channel` annotations in `faststream.rabbit.annotations` resolve to the primary connection and its default channel by default. With a broker-wide pool or a subscriber pool, handlers receive the subscriber’s connection and channel.

### Application-owned connections

To manage publisher connections yourself, pass an existing `aio_pika.pool.Pool` or implement `faststream.rabbit.ConnectionProvider`. Its `acquire()` method must return an asynchronous context manager that yields an `AbstractRobustConnection` to the same RabbitMQ server and virtual host.

FastStream exits the context manager when the operation finishes or is cancelled. The provider is responsible for releasing the connection, including handling cancellation during cleanup.

This example sends two reports to an existing `reports` queue. The application creates the pool inside the running event loop. Entering the pool's context first ensures the broker stops before the application closes the pool.

```python linenums="1" hl_lines="12-13 17-19"
{!> docs_src/rabbit/connection/provider.py !}
```
