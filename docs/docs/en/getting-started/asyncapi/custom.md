---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

# Customizing AsyncAPI Documentation for FastStream

In this guide, we will explore how to customize **AsyncAPI** documentation for your **FastStream** application. Whether you want to add custom app info, broker information, handlers, or fine-tune payload details, we'll walk you through each step.

## Prerequisites

Before we dive into customization, ensure you have an instance of the **AsyncAPI** specification. If you haven't done that yet, let's create a simple instance right now.

Copy the following code in your basic.py file:

```python linenums="1"
{! docs_src/getting_started/asyncapi/asyncapi_customization/basic.py !}
```

Now, when you run
```shell
{! docs_src/getting_started/asyncapi/serve.py [ln:17] !}
```
you should see the following documentation:

![HTML-page](../../assets/img/AsyncAPI-basic-html-short.png){ .on-glb loading=lazy }

## Setup Custom FastStream App Info

Let's start by customizing the app information that appears in your **AsyncAPI** documentation. This is a great way to give your documentation a personal touch. Here's how:

1. Locate the app configuration in your **FastStream** application.
2. Update the `title`, `version`, and `description` fields to reflect your application's details.
3. Save the changes.
4. Serve your **FastStream** app documentation.

Copy the following code in your basic.py file, we have highlighted the additional info passed to **FastStream** app:

```python linenums="1" hl_lines="9-20"
{! docs_src/getting_started/asyncapi/asyncapi_customization/custom_info.py !}
```

Now, when you run
```shell
{! docs_src/getting_started/asyncapi/serve.py [ln:17] !}
```
you should see the following in your general app documentation:

![HTML-page](../../assets/img/AsyncAPI-custom-info.png){ .on-glb loading=lazy }

Now, your documentation reflects your application's identity and purpose.

!!! note
    The `description` field in the above example supports `Markdown` text.

## Setup Custom Broker Information

The next step is to customize broker information. This helps users understand the messaging system your application uses. Follow these steps:

1. Locate the broker configuration in your **FastStream** application.
1. Update the `description` field.
1. Update the `specification_url` field with a non-sensitive URL if you want to conceal your broker's actual bootstrap server URL.
1. Save the changes.
1. Serve your **FastStream** app.

Copy the following code in your basic.py file, we have highlighted the additional info passed to the **FastStream** app broker:

```python linenums="1" hl_lines="5-9"
{! docs_src/getting_started/asyncapi/asyncapi_customization/custom_broker.py !}
```

Now, when you run
```shell
{! docs_src/getting_started/asyncapi/serve.py [ln:17] !}
```
you should see the description in your broker documentation:

![HTML-page](../../assets/img/AsyncAPI-custom-broker.png){ .on-glb loading=lazy }

Your **AsyncAPI** documentation now provides clear insights into the messaging infrastructure you're using.

## Setup Custom Handler Information

Customizing handler information helps users comprehend the purpose and behavior of each message handler. Here's how to do it:

1. Navigate to your handler definitions in your **FastStream** application.
1. Add descriptions to each handler using the `description` field.
1. For a subscriber, the consumer function's docstring can be used as the `description`.
1. Add titles to each handler using the `title` field adhering to [URI format](https://datatracker.ietf.org/doc/html/rfc3986).
1. Add a publishing schema to the publisher handler using the `schema` field.
1. Save the changes.
1. Serve your **FastStream** app.

Copy the following code in your basic.py file, we have highlighted the additional info passed to the **FastStream** app handlers:

```python linenums="1" hl_lines="16-31"
{! docs_src/getting_started/asyncapi/asyncapi_customization/custom_handler.py !}
```

Now, when you run
```shell
{! docs_src/getting_started/asyncapi/serve.py [ln:17] !}
```
you should see the descriptions in your handlers:

![HTML-page](../../assets/img/AsyncAPI-custom-handler.png){ .on-glb loading=lazy }

Now, your documentation is enriched with meaningful details about each message handler.

## Setup Payload Information via Pydantic Model

To describe your message payload effectively, you can use Pydantic models. Here's how:

1. Define Pydantic models for your message payloads.
2. Annotate these models with descriptions and examples.
3. Use these models as argument types or return types in your handlers.
4. Save the changes.
5. Serve your **FastStream** app.

Copy the following code in your basic.py file, we have highlighted the creation of payload info and you can see it being passed to the return type and the `msg` argument type in the `on_input_data` function:

```python linenums="1" hl_lines="11-14 18"
{! docs_src/getting_started/asyncapi/asyncapi_customization/payload_info.py !}
```

Now, when you run
```shell
{! docs_src/getting_started/asyncapi/serve.py [ln:17] !}
```
you should see the payload schema described in your documentation:

![HTML-page](../../assets/img/AsyncAPI-payload-info.png){ .on-glb loading=lazy }

Your **AsyncAPI** documentation now showcases well-structured payload information.

## Document an RPC reply

When a caller supplies a reply destination, FastStream can send the handler's
return value there automatically. Annotate the return type to document the
response in **AsyncAPI 3**.

```python linenums="1" hl_lines="21 23"
{! docs_src/getting_started/asyncapi/rpc.py !}
```

In the generated document, the `Greet` operation receives a `GreetingRequest`.
Its `reply` points to the `Greet:Reply` channel, whose message carries a
`Greeting`. The channel has no fixed address because the caller chooses it.
You can still attach publishers to the handler. Each has its own operation.

Use `reply_address_description` to explain where the caller receives the
reply. The default is `None`, which omits the description.

- RabbitMQ, NATS Core, and MQTT 5.0 use native reply addresses. FastStream
  adds the description to the reply channel (`channels["Greet:Reply"].description`
  in the example) and omits `reply.address`.
- For [MQTT 5.0](../../mqtt/rpc.md){.internal-link}, the request message
  also carries the description in `bindings.mqtt.responseTopic.description`.
- Kafka (AIOKafka and Confluent), Redis, and NATS JetStream read the address
  from the `reply_to` header. FastStream sets `reply.address.description`
  alongside `reply.address.location`.

Set `no_reply=True` on the subscriber to disable automatic replies and omit
`reply` from the document. Transports without automatic reply support and
AsyncAPI 2.6 documents also omit it.

For a FastAPI router, an explicit `response_model` takes precedence over the
return annotation. Set `response_model=None` to leave the reply schema
unconstrained. Without a model override, `-> None` describes an empty reply,
while `Any` or a missing annotation leaves the payload unconstrained.
For example, FastAPI encodes a return value annotated with `list[Decimal]`
as JSON numbers. With `response_model=list[Decimal]`, it encodes the values
as strings. A handler registered directly with `@router.broker.subscriber`
uses the broker's encoder, which also serializes these decimals as strings
with the default Pydantic serializer.

With the default codec, FastStream describes `str` and `str | None` replies
as `text/plain` and raw `bytes` as `application/octet-stream`.
If filtered handlers return both text and JSON, the reply channel lists
a separate message for each format. When several return types share a
format, their message lists the possible schemas under `anyOf`.

## Generate Schema.json, customize and serve it

To take customization to the next level, you can manually modify the schema.json file. Follow these steps:

1. Generate the initial schema.json by running
   ```shell
   {! docs_src/getting_started/asyncapi/serve.py [ln:9] !}
   ```
2. Manually edit the `asyncapi.json` file to add custom fields, descriptions, and details.
3. Save your changes.
4. Serve your **FastStream** app with the updated asyncapi.json by running
   ```shell
   {! docs_src/getting_started/asyncapi/serve.py [ln:21] !}
   ```

Now, you have fine-tuned control over your **AsyncAPI** documentation.

## Conclusion

Customizing **AsyncAPI** documentation for your **FastStream** application not only enhances its appearance but also provides valuable insights to users. With these steps, you can create documentation that's not only informative but also uniquely yours.

Happy coding with your customized **FastStream** **AsyncAPI** documentation!
