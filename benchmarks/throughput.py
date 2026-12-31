"""Throughput and contention benchmark: enqueue and claim+ack with several worker processes.

Usage (from the checkout, with the package installed): python benchmarks/throughput.py

Every run checks that each enqueued item was delivered exactly once; otherwise it exits non-zero
and writes no table. Method and limits: benchmarks/README.md.
"""

from __future__ import annotations

import argparse
import math
import multiprocessing
import os
import platform
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Literal

from durable_outbox import Outbox

Phase = Literal["enqueue", "claim+ack"]

LEASE_SECONDS = 3600.0  # far longer than a run, so lease expiry cannot cause a redelivery
PAYLOAD = {"to": "synthetic-recipient", "amount": 10, "note": "x" * 64}
START_TIMEOUT = 60.0
PHASE_TIMEOUT = 600.0
MEMORY_FILESYSTEMS = {"tmpfs", "ramfs"}
DEFAULT_OUT = Path(__file__).resolve().with_name("RESULTS.md")


class BenchmarkError(Exception):
    """The run is invalid: a worker failed or delivery was not exactly once."""


@dataclass
class Samples:
    """Raw observations of one phase, merged over all workers."""

    keys: list[str] = field(default_factory=list[str])
    latencies_ns: list[int] = field(default_factory=list[int])
    start_ns: int = 0
    end_ns: int = 0


def percentile(values: Sequence[int], q: float) -> int:
    """Nearest-rank percentile (an observed value, no interpolation)."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q / 100 * len(ordered)) - 1)]


def verify(expected: Sequence[str], delivered: Sequence[str], stats: dict[str, int]) -> list[str]:
    """Problems that make a no-crash run invalid; empty means exactly-once delivery."""
    seen = Counter(delivered)
    wanted = set(expected)
    problems: list[str] = []
    if lost := len(wanted - seen.keys()):
        problems.append(f"{lost} item(s) lost (never claimed and acked)")
    if repeated := sum(1 for n in seen.values() if n > 1):
        problems.append(f"{repeated} item(s) claimed more than once")
    if unknown := len(seen.keys() - wanted):
        problems.append(f"{unknown} unexpected item(s) delivered")
    nonzero = {status: n for status, n in stats.items() if n}
    if nonzero != {"done": len(wanted)}:
        problems.append(f"final state is {nonzero}, expected {len(wanted)} done")
    return problems


def filesystem_type(path: Path, mountinfo: str | None = None) -> str:
    """Filesystem type of the mount holding ``path`` (Linux); never returns a path."""
    if mountinfo is None:
        try:
            mountinfo = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
        except OSError:
            return "unknown"
    best_length, best_type = -1, "unknown"
    for line in mountinfo.splitlines():
        left, separator, right = line.partition(" - ")
        fields = left.split()
        if not separator or len(fields) < 5:
            continue
        mount = Path(fields[4].replace("\\040", " "))
        # ">=": a later mount over the same point hides the earlier one.
        if path.is_relative_to(mount) and len(mount.parts) >= best_length:
            best_length, best_type = len(mount.parts), right.split()[0]
    return best_type


def _work(phase: Phase, db: str, keys: list[str], barrier: Barrier, pipe: Connection) -> None:
    """One worker process. Opens its connection first, so startup is outside the timed window."""
    try:
        done: list[str] = []
        latencies: list[int] = []
        with Outbox(db) as box:
            barrier.wait(START_TIMEOUT)
            start = end = time.monotonic_ns()  # system-wide on Linux: comparable across processes
            if phase == "enqueue":
                for key in keys:
                    before = time.monotonic_ns()
                    box.enqueue(key, PAYLOAD)
                    end = time.monotonic_ns()
                    latencies.append(end - before)
                    done.append(key)
            else:
                while True:
                    before = time.monotonic_ns()
                    claim = box.claim(lease_seconds=LEASE_SECONDS)
                    if claim is None:
                        break
                    box.ack(claim.receipt)
                    end = time.monotonic_ns()
                    latencies.append(end - before)
                    done.append(claim.key)
        pipe.send(Samples(done, latencies, start, end))
    except BaseException as exc:
        barrier.abort()
        # No traceback or OS error text: both can contain local paths.
        detail = f": {exc}" if isinstance(exc, sqlite3.Error) else ""
        pipe.send(f"{type(exc).__name__}{detail}")


def run_phase(phase: Phase, db: Path, shares: list[list[str]]) -> Samples:
    """Run one phase with ``len(shares)`` processes released together by a barrier."""
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(len(shares))
    workers: list[tuple[BaseProcess, Connection]] = []
    results: list[Samples] = []
    errors: list[str] = []
    try:
        for keys in shares:
            receiver, sender = context.Pipe(duplex=False)
            process = context.Process(target=_work, args=(phase, str(db), keys, barrier, sender))
            process.start()
            sender.close()  # so a dead worker shows up as EOF
            workers.append((process, receiver))
        deadline = time.monotonic() + PHASE_TIMEOUT
        for _, receiver in workers:
            if not receiver.poll(max(0.0, deadline - time.monotonic())):
                raise BenchmarkError(f"{phase}: worker timed out")
            try:
                message = receiver.recv()
            except EOFError:
                errors.append("died without a result")
                continue
            if isinstance(message, Samples):
                results.append(message)
            else:
                errors.append(str(message))
    finally:
        for process, receiver in workers:
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join()
            receiver.close()
    if errors:
        # A broken barrier is only the echo of another worker's failure.
        cause = next((e for e in errors if not e.startswith("BrokenBarrierError")), errors[0])
        raise BenchmarkError(f"{phase}: worker failed ({cause})")
    return Samples(
        keys=[k for r in results for k in r.keys],
        latencies_ns=[n for r in results for n in r.latencies_ns],
        start_ns=min(r.start_ns for r in results),
        end_ns=max(r.end_ns for r in results),
    )


def _row(workers: int, phase: Phase, items: int, samples: Samples) -> str:
    seconds = (samples.end_ns - samples.start_ns) / 1e9
    p50, p99 = (percentile(samples.latencies_ns, q) / 1e6 for q in (50, 99))
    return f"| {workers} | {phase} | {items / seconds:.0f} | {p50:.2f} | {p99:.2f} |"


def run(workers: int, items: int, db_dir: Path) -> list[str]:
    """Benchmark one worker count on a fresh database and return its two table rows."""
    keys = [f"item-{i}" for i in range(items)]
    with tempfile.TemporaryDirectory(prefix=".bench-", dir=db_dir) as tmp:
        db = Path(tmp) / "bench.sqlite3"
        Outbox(db).close()
        enqueued = run_phase("enqueue", db, [keys[w::workers] for w in range(workers)])
        delivered = run_phase("claim+ack", db, [[] for _ in range(workers)])
        with Outbox(db, create=False) as box:
            stats = box.stats()
    if problems := verify(keys, delivered.keys, stats):
        raise BenchmarkError(f"{workers} worker(s): " + "; ".join(problems))
    return [
        _row(workers, "enqueue", items, enqueued),
        _row(workers, "claim+ack", items, delivered),
    ]


def report(rows: list[str], items: int, filesystem: str) -> str:
    usable = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    load = f"{os.getloadavg()[0]:.1f}" if hasattr(os, "getloadavg") else "unknown"
    return "\n".join(
        [
            "# Benchmark results",
            "",
            "Generated by `python benchmarks/throughput.py`; method and limits in "
            "[README.md](README.md). One machine, one run: not a performance promise.",
            "",
            f"* Date (UTC): {datetime.now(UTC):%Y-%m-%d}",
            f"* Python: {platform.python_implementation()} {platform.python_version()}",
            f"* SQLite: {sqlite3.sqlite_version} (WAL, synchronous=FULL)",
            f"* OS: {platform.system()} {platform.machine()}",
            f"* Filesystem: {filesystem}",
            f"* CPUs: {os.cpu_count()} ({usable} usable by the benchmark)",
            f"* 1-minute load average before the run: {load}",
            f"* Items per row: {items}; every item verified delivered exactly once",
            "",
            "| workers | phase | items/s | p50 ms | p99 ms |",
            "| ---: | --- | ---: | ---: | ---: |",
            *rows,
            "",
        ]
    )


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return value


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--items", type=_positive, default=1000, help="items per worker count")
    parser.add_argument(
        "--workers",
        type=lambda text: [_positive(n) for n in text.split(",")],
        default=[1, 2, 4, 8],
        help="comma-separated process counts (default: 1,2,4,8)",
    )
    parser.add_argument(
        "--db-dir", type=Path, default=Path(), help="where the throwaway databases live"
    )
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="markdown file to write")
    parser.add_argument(
        "--allow-memory-fs", action="store_true", help="accept tmpfs/ramfs (tests only)"
    )
    args = parser.parse_args(argv)
    try:
        db_dir: Path = args.db_dir.resolve(strict=True)
        filesystem = filesystem_type(db_dir)
        if filesystem in MEMORY_FILESYSTEMS and not args.allow_memory_fs:
            print(
                f"error: --db-dir is on {filesystem}, which never reaches a disk; "
                "choose a directory on a disk filesystem",
                file=sys.stderr,
            )
            return 2
        rows = [row for n in args.workers for row in run(n, args.items, db_dir)]
        text = report(rows, args.items, filesystem)
        args.out.write_text(text, encoding="utf-8")
    except BenchmarkError as exc:
        print(f"benchmark FAILED: {exc}", file=sys.stderr)
        return 1
    except (OSError, sqlite3.Error) as exc:
        reason = exc.strerror if isinstance(exc, OSError) else str(exc)
        print(f"benchmark FAILED: {type(exc).__name__}: {reason}", file=sys.stderr)
        return 1
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
