import argparse
import asyncio
import csv
import importlib
import json
import platform
import resource
import statistics
import subprocess  # ruff: ignore[suspicious-subprocess-import]
import sys
from collections.abc import Iterator, Sequence
from contextlib import AbstractAsyncContextManager, suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import psutil
from kafka_cases import KAFKA_CASES
from kafka_cases.prefill import delete_topic, prefill_topic

from faststream.__about__ import __version__

BENCHMARKS = {
    "kafka": KAFKA_CASES,
}

PREFILL_SIZES = (200_000, 500_000, 1_000_000)

REPEATS = 5

CASE_TIMEOUT_S = 1200
RSS_SAMPLE_INTERVAL_S = 0.5

RESULTS_DIR = Path(__file__).resolve().parent
CSV_REPORT = RESULTS_DIR / "new_benches.csv"
JSON_REPORT = RESULTS_DIR / "new_benches.jsonl"

FIELDNAMES = (
    "faststream_version",
    "scenario",
    "transport",
    "implementation",
    "broker",
    "comment",
    "N",
    "run_idx",
    "status",
    "prefetch",
    "max_poll_records",
    "fetch_max_bytes",
    "batch",
    "ack_mode",
    "measured_events",
    "events_per_second",
    "elapsed_time_s",
    "cpu_ms_per_1k",
    "peak_rss_mb",
    "rss_mb_median",
    "dropped",
    "duplicated",
    "spans_dropped",
    "measured_at",
    "python_version",
    "host_memory_gb",
)


class TestCase(Protocol):
    EVENTS_PROCESSED: int
    broker_type: str
    comment: str
    done: asyncio.Event
    window_start: tuple[float, float, int] | None
    window_end: tuple[float, float, int] | None
    dropped: int
    duplicated: int

    async def setup_method(self, prefill_messages: int, topic: str) -> None: ...

    def start(self) -> AbstractAsyncContextManager[None]: ...


# --- run subprocess ---------------------------------------------------------


def _load_case(case_ref: str) -> type[TestCase]:
    module_name, _, class_name = case_ref.partition(":")
    module = importlib.import_module(module_name)
    return getattr(module, class_name)


async def _sample_rss(process: psutil.Process, samples: list[float]) -> None:
    while True:
        samples.append(process.memory_info().rss / (1024**2))
        await asyncio.sleep(RSS_SAMPLE_INTERVAL_S)


def _peak_rss_mb() -> float:
    max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return max_rss / (1024**2) if sys.platform == "darwin" else max_rss / 1024


async def run_case(case_ref: str, topic: str, n: int) -> dict[str, Any]:
    case = _load_case(case_ref)()
    await case.setup_method(prefill_messages=n, topic=topic)

    process = psutil.Process()
    rss_samples_mb: list[float] = []
    timed_out = False

    async with case.start():
        sampler = asyncio.create_task(_sample_rss(process, rss_samples_mb))
        try:
            await asyncio.wait_for(case.done.wait(), timeout=CASE_TIMEOUT_S)
        except asyncio.TimeoutError:
            timed_out = True
        finally:
            sampler.cancel()
            with suppress(asyncio.CancelledError):
                await sampler

    row: dict[str, Any] = {
        "status": "timeout" if timed_out else "ok",
        "broker": case.broker_type,
        "comment": case.comment,
        "prefetch": getattr(case, "prefetch", None),
        "max_poll_records": getattr(case, "max_poll_records", None),
        "fetch_max_bytes": getattr(case, "fetch_max_bytes", None),
        "batch": getattr(case, "batch", None),
        "ack_mode": getattr(case, "ack_mode", None),
        "peak_rss_mb": round(_peak_rss_mb(), 2),
        "rss_mb_median": round(statistics.median(rss_samples_mb), 2)
        if rss_samples_mb
        else None,
        "dropped": case.dropped,
        "duplicated": case.duplicated,
        "spans_dropped": sys.modules["metrics"].spans_dropped()
        if "metrics" in sys.modules
        else None,
    }

    if case.window_start and case.window_end:
        (t0, cpu0, events0), (t1, cpu1, events1) = case.window_start, case.window_end
        measured = events1 - events0
        elapsed = t1 - t0
        row.update({
            "measured_events": measured,
            "elapsed_time_s": round(elapsed, 3),
            "events_per_second": round(measured / elapsed, 2) if elapsed else None,
            "cpu_ms_per_1k": round((cpu1 - cpu0) * 1000 / (measured / 1000), 3)
            if measured
            else None,
        })

    return row


# --- orchestrator -----------------------------------------------------------


def _implementation_of(case_ref: str) -> str:
    class_name = case_ref.rsplit(":", 1)[-1]
    if "Faststream" in class_name:
        return "Faststream"
    if "Pure" in class_name:
        return "Pure"
    return "Unknown"


def _spawn_case(case_ref: str, topic: str, n: int) -> dict[str, Any]:
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--run-case",
        case_ref,
        "--topic",
        topic,
        "--n",
        str(n),
    ]
    try:
        proc = subprocess.run(  # ruff: ignore[subprocess-without-shell-equals-true]
            cmd,
            cwd=RESULTS_DIR,
            stdout=subprocess.PIPE,
            text=True,
            timeout=CASE_TIMEOUT_S + 120,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return {"status": "timeout"}

    lines = proc.stdout.strip().splitlines()
    if proc.returncode != 0 or not lines:
        return {"status": f"error (exit {proc.returncode})"}
    return json.loads(lines[-1])


def _schedule(
    scenarios: dict[str, Sequence[str]],
) -> Iterator[tuple[int, str, str]]:
    for run_idx in range(REPEATS):
        for scenario, case_refs in scenarios.items():
            order = case_refs if run_idx % 2 == 0 else tuple(reversed(case_refs))
            for case_ref in order:
                yield run_idx, scenario, case_ref


def _append_csv(path: Path, fieldnames: Sequence[str], row: dict[str, Any]) -> None:
    write_header = not path.exists() or path.stat().st_size == 0
    with path.open("a", encoding="utf-8", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames, delimiter=";")
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def _append_json(path: Path, row: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as jsonfile:
        jsonfile.write(json.dumps(row) + "\n")


def _run_and_record(
    transport: str,
    scenario: str,
    case_ref: str,
    topic: str,
    n: int,
    run_idx: int,
) -> None:
    result = _spawn_case(case_ref, topic, n)

    row: dict[str, Any] = {
        "faststream_version": __version__,
        "scenario": scenario,
        "transport": transport,
        "implementation": _implementation_of(case_ref),
        "N": n,
        "run_idx": run_idx,
        **result,
        "measured_at": datetime.now(tz=timezone.utc).isoformat(),
        "python_version": platform.python_version(),
        "host_memory_gb": round(psutil.virtual_memory().total / (1024**3), 2),
    }
    print(
        f"{scenario} {row['implementation']} N={n} run_idx={run_idx}: "
        f"{row['status']}, EPS={row.get('events_per_second')}",
        file=sys.stderr,
    )

    _append_csv(CSV_REPORT, FIELDNAMES, row)
    _append_json(JSON_REPORT, row)


def _summarize() -> None:
    rows = [json.loads(line) for line in JSON_REPORT.read_text().splitlines() if line]
    groups: dict[tuple[str, str, int], list[float]] = {}
    for r in rows:
        eps = r.get("events_per_second")
        if eps is not None:
            groups.setdefault((r["scenario"], r["implementation"], r["N"]), []).append(
                eps
            )
    summary = RESULTS_DIR / "new_benches_summary.csv"
    with summary.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow((
            "scenario",
            "implementation",
            "N",
            "repeats",
            "eps_median",
            "eps_stddev",
        ))
        for (scenario, impl, n), vals in sorted(groups.items()):
            w.writerow((
                scenario,
                impl,
                n,
                len(vals),
                round(statistics.median(vals), 2),
                round(statistics.pstdev(vals), 2) if len(vals) > 1 else 0,
            ))


def orchestrate() -> None:
    for transport, scenarios in BENCHMARKS.items():
        for n in PREFILL_SIZES:
            print(f"Pre-filling {n} messages...", file=sys.stderr)
            topic = asyncio.run(prefill_topic(n))
            try:
                for run_idx, scenario, case_ref in _schedule(scenarios):
                    _run_and_record(transport, scenario, case_ref, topic, n, run_idx)
            finally:
                asyncio.run(delete_topic(topic))
    _summarize()


# --- entrypoint --------------------------------------------------------------


async def _main_run_case(case_ref: str, topic: str, n: int) -> None:
    row = await run_case(case_ref, topic, n)
    sys.stdout.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-case", help="module:Class to run in this subprocess")
    parser.add_argument("--topic")
    parser.add_argument("--n", type=int)
    args = parser.parse_args()

    if args.run_case:
        asyncio.run(_main_run_case(args.run_case, args.topic, args.n))
    else:
        orchestrate()
