---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
description: >-
  Connect FastStream to a Redis master through Sentinel, configure discovery
  separately from Redis commands, and handle a master failover.
search:
  boost: 10
---

# Redis Sentinel Broker

## Overview

`RedisSentinelBroker` asks [Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/){.external-link target="_blank"} for the address of the current Redis master.
When Sentinel promotes a replica, the broker can reconnect to the new master using the same group name.

## When to Use

| Deployment | Broker |
| --- | --- |
| A Redis server at a fixed address | [`RedisBroker`](index.md){.internal-link} |
| A master and replicas monitored by Sentinel | `RedisSentinelBroker` |
| Keys distributed across Redis Cluster shards | [`RedisClusterBroker`](cluster.md){.internal-link} |

## Connecting

Pass the Sentinel nodes in `sentinels` and the group name from `sentinel monitor` in `sentinel_master_name`.
Both are required. The broker accepts a list or tuple of `(host, port)` pairs.

To try this example from the FastStream repository, run `just redis-sentinel-up` to start the
[local Sentinel service](../getting-started/contributing/CONTRIBUTING.md#redis-sentinel-tests){.internal-link}.
The example publishes an order after the subscriber starts.

```python linenums="1" hl_lines="4-9"
{!> docs_src/redis/sentinel/broker.py !}
```

Save the example as `orders.py` and run `faststream run orders:app`. The subscriber logs `Processing order-123`.

For your own deployment, replace the local address with the addresses of your Sentinel nodes and use the group name they monitor.
The application must be able to reach both the Sentinel nodes and the Redis address they return.

### Connection options

The example sets a two-second socket timeout for the Redis master and a one-second timeout for Sentinel discovery.
Set the database (`db`) and [security options](security.md){.internal-link} for the master on the broker.
With `rediss://` or TLS enabled through `security`, the broker still discovers the master through Sentinel.
If the Sentinel nodes require credentials or TLS, configure those separately in `sentinel_kwargs`.

When you omit `sentinel_kwargs`, redis-py copies supported `socket_*` options from the broker to its Sentinel clients.
Passing an explicit mapping, even `{}`, replaces those inherited options.
`socket_type` applies only to the master. Sentinel clients can inherit `socket_read_size` with redis-py 8.x.

## How Failover Works

On reconnect, the connection pool asks Sentinel for the current master.
Publishers and subscribers can resume on the new master without changing the configured addresses.
An operation in progress during promotion can still fail.

!!! warning "Pub/Sub during failover"
    A subscriber can miss messages published while it reconnects.
    [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/){.external-link target="_blank"} does not replay missed messages.
    If consumers need to read earlier entries, consider [Redis Streams](streams/index.md){.internal-link}.

`await broker.stop()` closes the connections to both the master and the Sentinel nodes.
Starting the broker again creates a new client that discovers the current master.

## FastAPI Integration

`RedisSentinelRouter` builds a `RedisSentinelBroker` with the same discovery settings.

!!! note "Deprecated import"
    The built-in `faststream.redis.fastapi` module is deprecated.
    See the [FastAPI integration guide](../getting-started/integrations/fastapi/index.md){.internal-link} for the standalone package.

```python linenums="1" hl_lines="5-8"
{!> docs_src/redis/sentinel/router.py !}
```

## Feature Support

`RedisSentinelBroker` supports [Lists](list/index.md){.internal-link}, [Streams](streams/index.md){.internal-link}
with [XAUTOCLAIM](streams/claiming.md){.internal-link}, [Pub/Sub](pubsub/index.md){.internal-link}
and [pipelines](pipeline.md){.internal-link}.

!!! note "redis-py 5.0.0"
    Pub/Sub subscriptions through Sentinel fail on redis-py 5.0.0. Upgrade the driver if you use Pub/Sub.
    The same subscription works on redis-py 5.3.1.

## Migration from RedisBroker

1. Replace `RedisBroker` with `RedisSentinelBroker`. Keep your subscriber and publisher declarations.
2. Supply `sentinels` and `sentinel_master_name`. Sentinel determines the master address even if the URL specifies a host and port.
3. Remove `connection_pool_class` if you set it. The broker requires a Sentinel-managed pool and raises `SetupError` for a custom pool.

## References

- [Redis Sentinel documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/){.external-link target="_blank"}
- [Sentinel client specification](https://redis.io/docs/latest/develop/reference/sentinel-clients/){.external-link target="_blank"}
