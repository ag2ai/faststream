# ZeroMQ with pyzmq

Install the optional transport:

```shell
pip install 'faststream[zmq]'
```

`ZMQBroker` is a thin client over
[pyzmq](https://pyzmq.readthedocs.io/en/latest/){.external-link target="_blank"}.
ZeroMQ connects peers directly. It does not require a separate broker server.
Routers and client methods accept an endpoint address or an alias.
The optional keyword-only `endpoint_aliases` mapping supplies aliases for physical endpoints.
`ZMQBroker` options are keyword-only. Pattern routers take an endpoint address
or alias as their first positional argument; the integration creates the sockets.
Pre-created `zmq.Socket` objects are not accepted.

!!! warning "Windows requires a selector event loop"
    The default Windows `ProactorEventLoop` lacks the `add_reader()` method
    that pyzmq needs. The `zmq` extra does not install Tornado. Choose a
    `SelectorEventLoop` when you start the application. FastStream leaves
    your event loop policy unchanged.

    With the FastStream CLI, install `faststream[zmq,cli]` and run
    `faststream run main:app --loop asyncio:SelectorEventLoop`.

    On Python 3.12 and later, use
    `asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)`.
    On Windows with Python 3.10 or 3.11, call
    `asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())`
    before `asyncio.run(main())`.

    If an ASGI server starts the event loop, configure the server to use a
    selector loop. On Windows this loop does not support asyncio subprocesses.

## Router pipeline

```python linenums="1"
{!> docs_src/zmq/basic.py !}
```

Run this application with `faststream run docs.docs_src.zmq.basic:app`.
On Windows, append `--loop asyncio:SelectorEventLoop`.
Each router has one endpoint and a fixed socket pattern:

| Router | Subscriber | Publisher |
| --- | --- | --- |
| `PushPullRouter(endpoint)` | `.subscriber()` uses PULL | `.publisher()` uses PUSH |
| `PubSubRouter(endpoint)` | `.subscriber(topic)` uses SUB | `.publisher(topic)` uses PUB |
| `ReqRepRouter(endpoint)` | `.subscriber()` uses REP | `.publisher().request(...)` uses REQ |

Include standalone routers with `broker.include_routers(...)`, or create and
include one through `broker.router(endpoint, pattern=ZMQPattern.PUB_SUB)`.
The factory defaults to `PushPullRouter`. It returns a typed router and registers
it immediately. Use `broker.subscriber(endpoint)` and `broker.publisher(endpoint)`
as shortcuts for a single PUSH/PULL handler or publisher.
The routers inherit dependencies, middleware, codecs and lifecycle from the broker.
By default PULL, PUB and REP bind. PUSH, SUB and REQ connect.
Use `subscriber_bind` and `publisher_bind` on a router to reverse the roles.
A subscriber or publisher can override its role with `bind`. Each physical
endpoint needs exactly one side to bind. REQ always connects.

The three patterns cover PUSH/PULL, PUB/SUB and REQ/REP. They do not create
ROUTER/DEALER, XPUB/XSUB, PAIR, STREAM or other pyzmq socket types.

## Aliases and socket patterns

| Setting | Default | Meaning |
| --- | --- | --- |
| `endpoint_aliases` | Empty | Map an alias to a `tcp://`, `inproc://` or `ipc://` address. |
| `zmq_context` | New owned context | Share an external `zmq.asyncio.Context` for inproc. |
| `send_timeout` | `5.0` | Send timeout in seconds. |
| `socket_options` | Bounded defaults | Set native socket options before bind or connect. |
| `max_requests` | `100` | Maximum simultaneous transient REQ sockets. |

Define a router with an alias at module level and supply its address when
creating the broker. The broker resolves aliases before opening sockets.
Unknown aliases, conflicting patterns and conflicting bind settings for the
same socket role raise `SetupError`. A router prefix applies only to PUB/SUB
topics. It leaves aliases and addresses unchanged.

PUSH/PULL distributes a message to one receiver. Different logical topics need
different endpoints. There is no topic filter on PULL. Multiple producers and
consumers may connect to the same physical route across processes.
An alias and its explicit address share the same socket and receive loop.

PUB/SUB broadcasts to matching subscribers. A SUB filter matches the byte prefix
of the first frame. An empty topic subscribes to every prefix. MQTT wildcards
and Redis glob patterns are not supported. Topics sharing a PUB/SUB endpoint
must use identical transport options. One receiving socket has one receive loop.
For `PubSubRouter`, the constructor selects the endpoint or alias. The first
argument of `subscriber` is the prefix filter; that of `publisher` is the topic
placed in the first frame. An empty subscriber topic receives all topics
within the router prefix. The endpoint alias never becomes the topic.

ZeroMQ filters incoming messages using all active prefixes on the SUB socket.
FastStream checks the first frame against each prefix to select all matching
handlers. By default the handlers run sequentially. Set `max_workers` on a
PULL or SUB subscriber to process messages concurrently. REP requires one worker.

```python linenums="1"
{!> docs_src/zmq/pubsub.py !}
```

PUB/SUB can lose messages while subscriptions connect and when queues fill.
A successful send is not a delivery acknowledgement. Applications that need a
startup handshake must provide one; a fixed sleep is not a delivery guarantee.

## Standalone client and native access

```python linenums="1"
{!> docs_src/zmq/client.py !}
```

Start a receiver bound to port 5555 before running `publish()`. A client without
subscribers opens only outbound sockets. Publisher objects support
`publisher.publish(message)` and `publisher.request(...)`.
| Client call | Socket |
| --- | --- |
| `await client.publish(message, endpoint)` | PUSH |
| `await client.publish(message, endpoint, topic="orders.created")` | PUB |
| `await client.request(message, endpoint)` | REQ |

An explicit empty topic sends a PUB message with an empty first frame.
Use `bind` on `publish` to change the outgoing socket role.

`await broker.connect()` returns a connection with `.context` and
`.socket(endpoint, "publisher" | "subscriber")`. The connection owns these sockets.
Native operations must stay in the same thread and event loop. Do not receive
from a socket while a FastStream subscriber receives from it.

DI annotations in `faststream.zmq.annotations` include `Client`, `Context`,
`Socket`, `ZMQBroker` and `ZMQMessage`. `Socket` refers to the current message's
socket, so use it only inside a real handler. In fake tests there is no native socket.

```python linenums="1"
{!> docs_src/zmq/native.py !}
```

PUSH/PULL and REQ/REP use `[body]`. PUB/SUB uses `[topic, body]`.
These are ordinary ZeroMQ frames, with no FastStream marker or metadata envelope.
The default decoder tries JSON, then UTF-8 text, otherwise returns bytes. A UTF-8
byte string can therefore decode as text or JSON; use a custom codec or decoder
when peers need a different representation. The original body remains available
as `message.body`, and multipart frames as `message.raw_message.frames`.
A custom parser can accept an arbitrary multipart layout. Pickle is never used.

ZeroMQ has no message headers or content-type/correlation metadata properties.
Explicit nonempty `headers` or `correlation_id` are rejected with
`FeatureNotSupportedException`, including publisher defaults and `request()`.
A received message has empty headers and correlation ID; its locally generated
message ID does not represent an ID sent by the peer. REQ/REP matches replies
through its socket state and does not require a correlation ID.

## Inproc and context ownership

`tcp://` works across processes. `inproc://` requires the same process and the same
native context on every participant. Matching endpoint text alone is insufficient.
`ipc://` uses native OS support and is not portable to every platform.

```python linenums="1"
{!> docs_src/zmq/shared_context.py !}
```

A broker closes its sockets. It terminates only the context it created.
The owner of an external context must terminate it after stopping every participant.
`TestZMQBroker` is a separate in-memory test double; it does not test libzmq inproc.

## Request/reply

```python linenums="1"
{!> docs_src/zmq/rpc.py !}
```

Start the broker before calling `request()`. A REP server processes requests
sequentially. Each client request uses a separate REQ socket, closed in `finally`.
`timeout` includes waiting for a concurrency slot, send and receive. A timeout
does not prove that the server skipped the request. Requests require
`publisher_bind=False`; a transient REQ socket cannot share a bound address.

Handler, parser and serialization failures are logged on the server. The adapter
sends no synthetic error or empty success reply: the client reaches its timeout.
The server recreates the REP socket after a failure so subsequent requests can
be processed. `no_reply=True` also sends no response. Applications that need
remote error details must define them in their payload schema.

## FastAPI and observability

```python linenums="1"
{!> docs_src/zmq/fastapi.py !}
```

Use `faststream.zmq.fastapi.ZMQRouter` as the HTTP integration and include
the same pattern routers with `include_router`. HTTP and ZeroMQ share the FastAPI lifespan. Use `zmq_context` for an external native
context on this router; its `context` parameter is the FastStream ContextRepo.

Optional middleware is available from `faststream.zmq.opentelemetry` and
`faststream.zmq.prometheus`. Tracing records local spans without injecting
metadata into frames. Trace context is not propagated between peers. Metrics describe local sends, receives and handler execution.
They do not confirm peer processing. Labels use configured logical topics.

AsyncAPI supports versions 2.6 and 3.0. Channels retain logical names and describe
the physical endpoint, pattern, socket role and wire format. There is no invented
standard ZeroMQ binding. A browser cannot open a native ZeroMQ socket.

ZeroMQ provides no broker acknowledgements, persistence, consumer groups,
redelivery or exactly-once delivery here. Batch publishing, application retries,
ROUTER/DEALER RPC, CURVE and WebSocket transport are outside this integration.
`ping()` reports local connection readiness; it does not test a remote peer.
