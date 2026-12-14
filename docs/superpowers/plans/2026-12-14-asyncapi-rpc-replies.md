# AsyncAPI RPC Replies Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Document automatic subscriber responses in the AsyncAPI 3 document served and exported by FastStream.

**Architecture:** Ask the subscriber specification for reply payloads after preparing handler metadata. The broker supplies transport facts. The v3 generator owns channel allocation and references, including distinct output schemas when validation and serialization differ.

**Tech Stack:** Python 3.11+, FastDepends 4, Pydantic v2, MsgSpec, optional FastAPI, pytest and syrupy, on PR #3334 (`9255eed8f`).

**Spec:** [RPC reply design](../specs/2026-12-14-asyncapi-rpc-replies-design.md)

## Global Constraints

- Keep AsyncAPI 2.6 output, broker behavior and public decorators unchanged.
- Skip hidden, handlerless, unsupported and `no_reply=True` subscriptions.
- Reuse the current dependencies. Run named test files with the existing virtual environment. Leave all changes uncommitted.

## Review Focus

- A subscriber title containing a slash or tilde must produce resolvable references.
- A user channel named `RPC:Reply` must survive generation.
- An input model reused as output must keep its input aliases.
- A JetStream batch flag ignored by a concurrent subscriber must allow replies.
- Explicit FastAPI `response_model=None` must override the annotated result.

---

### Task 1: Reply payloads and references

**Files:** `faststream/_internal/endpoint/subscriber/{specification,usecase}.py`,
`faststream/specification/asyncapi/v3_0_0/{generate,reply,schema/operations,schema/__init__}.py`,
`tests/asyncapi/base/v3_0_0/{arguments,reply}.py`, `tests/asyncapi/rabbit/v3_0_0/test_arguments.py` and affected v3 expectations.

**Interfaces:** Consume prepared handler calls. Provide `SubscriberSpecification.get_reply_payloads(self) -> list[dict[str, Any]]` and `Operation.reply: OperationReply | None`.

- [x] Add `test_rpc_reply` asserting `reply["channel"] == {"$ref": "#/channels/RPC:Reply"}` and the message reference ends in `/messages/Message` and resolves to `Out`.
- [x] Run `python -m pytest tests/asyncapi/rabbit/v3_0_0/test_arguments.py -k reply` and confirm the missing reply.
- [x] Add cases for disabled replies, multiple publishers, unrestricted, null, nested, filtered and equal payloads. Test `test_reply_name_collision`, escaped titles, repeated generation and differing input and output aliases.
- [x] Check MsgSpec objects, lists and recursive references with `test_msgspec_reply`. Use FastDepends 4's `get_response_schema()` and PR #3334's schema utilities. Add the reply models, collect replies in the v3 generator, allocate dedicated channels after user names are known, deduplicate identical schemas and use `anyOf` for distinct choices.
- [x] Check the same tests pass, update exact snapshots and isolate request-only assertions. Verify v2 fixtures and multi-address cases.

### Task 2: Transport metadata

**Files:** `faststream/{kafka,confluent,redis,mqtt,nats}/subscriber/specification.py`, `faststream/nats/subscriber/{config,factory}.py`, corresponding `tests/asyncapi/<broker>/v3_0_0/test_arguments.py` and snapshots.

**Interfaces:** Consume task 1. Expose reply capability and optional header through subscriber specifications.

- [x] Add broker tests asserting `reply["address"] == {"location": "$message.header#/reply_to"}` for header transports, omission for native destinations and no reply for MQTT 3.1.1 and batch JetStream. Check the concurrent case with `max_workers=2`.
- [x] Run `python -m pytest tests/asyncapi/*/v3_0_0/test_arguments.py -k reply` and confirm failures.
- [x] Supply the transport metadata from broker-specific code following the spec table. Keep shared code independent of broker imports.
- [x] Re-run the tests, check snapshot changes.

### Task 3: FastAPI responses and user documentation

**Files:** `faststream/_internal/fastapi/{router,route,get_dependant}.py` as needed, `tests/asyncapi/base/v3_0_0/fastapi.py`, `docs/docs/en/getting-started/asyncapi/custom.md`, `docs/docs_src/getting_started/asyncapi/rpc.py`, `tests/docs/getting_started/asyncapi/test_rpc.py`.

**Interfaces:** Supply the effective return annotation and alias policy to the shared task 1 payload builder.

- [x] Add tests for `response_model=Out`, an omitted model, explicit `None` with `-> Out` and `response_model_by_alias=False`. Expect the public output model, inferred model, unrestricted body and field names respectively.
- [x] Run `python -m pytest tests/asyncapi/*/v3_0_0/test_fastapi.py -k reply` to confirm failures.
- [x] Preserve model and alias metadata separately from runtime serialization. Resolve return annotations only when building a reply.
- [x] Add a tested RabbitMQ example and explain automatic replies in the common guide. Re-run the FastAPI tests and snippet tests.
- [x] Validate the served and exported document, follow local references and run the AsyncAPI and related tests. Run `just linter`, `just mypy`, `just static-analysis`, pre-commit on all changed files and `just docs-check`. Investigate failures.
