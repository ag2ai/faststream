# Document RPC replies in AsyncAPI 3

## Purpose

In [issue #1586](https://github.com/ag2ai/faststream/issues/1586), a RabbitMQ
subscriber accepts `In` and returns `Out`. Today the generated document contains
only `In`. A caller using `faststream docs serve` or exported JSON or YAML should
be able to find the response type for that operation without registering a
publisher. This applies to regular subscribers and FastStream's FastAPI routers.

## Approaches

We chose **A** in decision 7. The AsyncAPI 3 generator requests reply payloads
from a shared method on `SubscriberSpecification` after `sub.schema()` prepares
the handlers. Each broker supplies its own reply capability and address metadata.
The generator owns the AsyncAPI 3 channel, message references and operation reply.
This keeps type extraction in one place and avoids inspecting return types for
AsyncAPI 2.6. It requires a separate step when assembling receive operations.

The implementation is stacked on [PR #3334](https://github.com/ag2ai/faststream/pull/3334)
at `9255eed8f`. Use the selected FastDepends 4 serializer's response schema and
the base branch's reference handling for Pydantic, MsgSpec and custom backends.

**B** would extend the shared operation model with a reply message and populate
it in each broker's schema builder, following [PR #2635](https://github.com/ag2ai/faststream/pull/2635).
This makes the reply available to other specification formats. It also duplicates
assembly across brokers and needs a version check or deferred computation to
avoid doing extra work in 2.6.

Keep the PR's `OperationReply` and `OperationReplyAddress` concepts and reuse the
handler's return metadata. Adapt the references to the
[AsyncAPI 3.0 Operation Reply Object](https://www.asyncapi.com/docs/reference/specification/v3.0.0#operationReplyObject).

## Agreed behavior

### When to document a reply

An included subscriber with a handler and automatic reply support gets a
`reply` on each generated receive operation. It documents what the caller can
receive when it provides a reply destination. Skip reply generation entirely for
`no_reply=True`, hidden subscriptions, and transports without automatic replies.
Do not add replies to HTTP routes or publisher operations.

**Decision 1.** A reply has a dedicated channel with no fixed address. FastStream
can send the same result to the caller's destination and to all publishers on
the handler. Keep every publisher independent, including when automatic replies
are disabled.

**Decision 4.** Only set `reply.address.location` when the standard parser reads a
message header that an AsyncAPI runtime expression can identify. An absent
location still allows a reply channel and typed message.

| Transport | Automatic reply | Location |
| --- | --- | --- |
| Kafka and Confluent Kafka | Yes | `$message.header#/reply_to` |
| Redis | Yes | `$message.header#/reply_to` |
| NATS JetStream, individual deliveries | Yes | `$message.header#/reply_to` |
| NATS JetStream, batch pull deliveries | No | Omit the entire reply |
| NATS Core | Yes | Omit, the destination comes from the NATS reply subject |
| RabbitMQ | Yes | Omit, the destination is an AMQP message property |
| MQTT 5.0 | Yes | Omit, the destination is the Response Topic property |
| MQTT 3.1.1 | No | Omit the entire reply |

Use the subscriber type selected by the NATS factory. The batch parser leaves
`reply_to` empty. When `max_workers > 1` makes the factory ignore the batch flag,
the concurrent pull subscriber still handles individual messages and can reply.
Keep KeyValue and Object Storage watchers excluded as they are today.

### Which payload to show

| Declaration | Documented payload |
| --- | --- |
| FastAPI with an explicit model, including a collection type | The declared `response_model` even if the return annotation differs (decision 5) |
| FastAPI with explicit `response_model=None` | Unconstrained, even with a return annotation (decision 5) |
| Regular subscriber or FastAPI with the model argument omitted | Use the return annotation when available |
| `-> None` with no model override | Empty response, represented by the existing null payload convention (decision 2) |
| Missing return annotation or `Any` with no model override | Unconstrained schema (decision 3) |

**Decision 6.** A subscription with filtered handlers has a single reply message.
Collapse equal payload schemas. For different payloads use JSON Schema
[`anyOf`](https://json-schema.org/understanding-json-schema/reference/combining#anyof)
so overlapping results are valid. Keep any unconstrained branch alongside the
documented types. Preserve input message composition.

## Proposed implementation details

These are engineering choices for the builder. Keep the agreed behavior above
if a different internal structure fits the implementation better.

- Use the subscriber's existing reply flag. Obtain transport facts from its
  specification, including whether NATS uses JetStream and the configured MQTT
  version. Keep broker imports out of the shared generator.
- Read the resolved return type from the existing FastDepends handler metadata.
  Preserve the distinction between an omitted FastAPI model and explicit
  `None` through the FastAPI wrapper and its dependency metadata. Keep FastAPI
  optional and leave runtime validation and serialization untouched.
- Describe the output of the standard encoder. With Pydantic v2, generate reply
  schemas in [serialization mode](https://docs.pydantic.dev/latest/concepts/json_schema/)
  so they include computed fields and output aliases. Use aliases for the
  standard FastStream encoder. For an explicit FastAPI model, respect
  `response_model_by_alias`. FastDepends 4 requires Pydantic v2. Keep the input schema
  unchanged even if the same model has different input and output shapes.
- Reuse schema generation for model, primitive and collection types. Treat an
  opaque `Response` wrapper as an unknown body unless a model override supplies
  its type. If a valid handler's return annotation cannot be expressed as JSON
  Schema, use an unconstrained reply for that type. Keep unrelated errors visible.
- Use a separate channel per input channel. Derive its key from the existing
  channel key with a `:Reply` suffix. Reuse its server references. Use the
  existing reference encoder for special characters. Reserve user channel and
  component keys first and resolve generated name conflicts deterministically.
- Reuse the normal message and schema registration path. Preserve nested
  references, avoid overwriting existing schemas, and keep repeated generation
  stable. A reply adds no separate send operation.

In the example with `title="RPC"`, the reply channel owns one `Message`.
Following its references leads to the `Out` schema.

```text
operations.RPC
  channel         -> #/channels/RPC
  messages[0]     -> #/channels/RPC/messages/SubscribeMessage
  reply.channel   -> #/channels/RPC:Reply
  reply.messages[0]
    -> #/channels/RPC:Reply/messages/Message
    -> #/components/messages/RPC:Reply:Message
    -> payload.$ref = #/components/schemas/Out
```

## Boundaries and verification

Keep AsyncAPI 2.6 output, public decorator signatures, broker behavior and
existing request and publisher documentation intact. Leave custom parser
introspection, per-message FastAPI filtering, new serializer backends and
changes to external documentation renderers outside this feature.

1. Reproduce the issue for RabbitMQ and FastAPI. Follow the generated references
   from the operation to both `In` and `Out`. Check the example in the served
   documentation and in exported JSON and YAML.
2. Cover the transport and type tables, filtered handlers, nested models, custom
   titles, repeated generation, several addresses, multiple brokers, and
   collisions. Compare a model with different input and output aliases and a
   computed field against its encoded reply. Check both FastAPI alias settings,
   batch and concurrent JetStream pull, and handlers with multiple publishers.
   Check that disabled replies leave no generated channels or components.
3. Keep exact assertions for the existing behavior. Update affected AsyncAPI 3
   snapshots and test unchanged 2.6 output, including a return type that would
   otherwise trigger reply schema construction.
4. Validate an example against the official AsyncAPI 3.0 schema and check
   reference targets explicitly. Use the AsyncAPI parser used by Studio where
   available. Run the repository's tests and static checks. Add a user guide
   example explaining how to declare a reply and disable it.
