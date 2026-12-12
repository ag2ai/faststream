# Benchmarks

Drain benchmarks comparing FastStream subscribers with the raw client they wrap
(currently Kafka: FastStream `KafkaBroker` vs. pure `aiokafka`). Each case
consumes a pre-filled topic and reports throughput, CPU cost and memory.

## How to run

From the repository root:

```bash
./benchmarks/benches.sh
```

The script:

1. starts Kafka, Postgres (seeded from `seed_db.sql`) and the OTel collector
   from `benchmarks/docker-compose.yaml`;
2. runs `benchmarks/bench.py` in a `python3.12` container limited to
   `--cpus=0.5 --memory=256m`, with the repository root mounted and dependencies
   installed by `uv sync --group benchmarks`, so FastStream is the checked-out
   code, not a PyPI release;
3. tears the containers down on exit.

Results are appended to `benchmarks/new_benches.csv` and
`benchmarks/new_benches.jsonl`. Both files only get a header when they are
created, so move old files aside after the set of columns changes.

## How a run works

`bench.py` is an orchestrator. For every size in `PREFILL_SIZES` it:

1. creates a fresh single-partition topic, writes N messages to it and checks
   the end offset equals N (`kafka_cases/prefill.py`);
2. runs every case `REPEATS` times. The loop order is
   repeat → scenario → implementation, and the FastStream / pure order flips on
   every other repeat, so drift on the host does not land on one side;
3. deletes the topic.

Each case runs in its own subprocess (`bench.py --run-case module:Class`) and
prints one JSON row back. A fresh process per run keeps `ru_maxrss`, the
Prometheus registry, the global tracer provider and the metrics HTTP server
separate between cases, and the container CPU limit applies to the consumer
alone.

Every run consumes with a fresh `group_id`, so offsets are really committed
and one pre-filled topic serves all runs for a given N.

Inside the case, the message key carries the sequence number. The case records
`perf_counter()`, `process_time()` and the processed count after the first 5%
of messages (warm-up) and again on the last message, then signals the
orchestrator. Connect and shutdown time is therefore not measured.
`bench.py` waits for that signal (with a timeout) and samples RSS meanwhile.

## Scenarios

| Scenario        | What the handler does                                      |
|-----------------|------------------------------------------------------------|
| `test_basic`    | Consume the message, no validation                         |
| `test_pydantic` | Validate into a Pydantic model                             |
| `test_msgspec`  | Validate into a msgspec `Struct`                           |
| `test_metrics`  | Pydantic + Prometheus metrics + OpenTelemetry tracing      |
| `test_sql`      | As `test_metrics`, plus an indexed Postgres lookup by name |

Both implementations of a scenario use the same consumer settings
(`MAX_POLL_RECORDS`, `FETCH_MAX_BYTES` in `kafka_cases/test_basic.py`) and
auto-commit.

## Report columns

| Column                                   | Meaning                                                                 |
|------------------------------------------|-------------------------------------------------------------------------|
| `status`                                 | `ok`, `timeout` or `error (exit N)`                                     |
| `measured_events`                        | Messages inside the measured window (N minus warm-up)                   |
| `events_per_second`                      | `measured_events / elapsed_time_s`                                      |
| `elapsed_time_s`                         | Wall time of the measured window                                        |
| `cpu_ms_per_1k`                          | Process CPU time (all threads) per 1000 messages in the window          |
| `peak_rss_mb`                            | `ru_maxrss` of the case process                                         |
| `rss_mb_median`                          | Median of RSS samples taken every 0.5 s while consuming                 |
| `dropped` / `duplicated`                 | Sequence gaps / repeats observed by the consumer                        |
| `spans_dropped`                          | Spans ended but never exported (`BatchSpanProcessor` queue overflow)    |
| `max_poll_records` / `fetch_max_bytes`   | Consumer fetch settings used by the case                                |
| `ack_mode`                               | Commit mode (`ack_first` for FastStream, `auto_commit` for aiokafka)    |

## Adding a case

1. Write a class using `SequenceTrackingMixin` with
   `async def setup_method(self, prefill_messages: int, topic: str)` and an
   async context manager `start()` that consumes until stopped. Call
   `self._track_message(key)` once per message.
2. Register it as a `"module:Class"` string in `kafka_cases/__init__.py`.
   Do not import case modules in the orchestrator: some of them start
   process-wide metrics and tracing on import.
