# Throughput and contention benchmark

One command, from the checkout, with the package installed (`pip install -e .`):

```bash
python benchmarks/throughput.py
```

It rewrites [RESULTS.md](RESULTS.md) and prints the same table. It needs no network and only the
standard library. Options: `--items`, `--workers 1,2,4,8`, `--db-dir` (default: current
directory), `--out`. Run time is dominated by the disk: expect a few minutes on a slow one.

## Method

* For each worker count, a fresh database in a temporary directory under `--db-dir`, removed
  afterwards. tmpfs/ramfs is refused, because a commit there never reaches a disk.
* Workers are separate processes (`spawn`), each with its own `Outbox` connection and the library
  defaults (WAL, `synchronous=FULL`, 30 s busy timeout).
* Each worker imports and opens the database first, then waits on a barrier. Process startup is
  not timed.
* **enqueue**: the workers split the items and insert them concurrently, one transaction each.
* **claim+ack**: the same number of *new* processes drain that queue. One operation is `claim()`
  followed by `ack()` (two write transactions), with no send in between.
* `items/s` = items / (last operation end - first worker start). `p50`/`p99` are nearest-rank
  per-operation latencies over all workers, including time waiting for SQLite's write lock.
* Exactly-once check: every enqueued key is claimed and acked once, none is missing, repeated or
  unknown, and all rows end `done`. Any violation or worker error exits non-zero and writes no
  table. Leases last one hour, so expiry cannot cause a redelivery during a run.

## Limits

* One machine's measurement. Commits are `fsync`-bound, so the disk, filesystem, mount options,
  virtualisation and other load dominate the numbers. Do not extrapolate; run it on your host.
* Each row is a single run. On a shared machine, repeated runs can differ by tens of percent, and
  tail latencies by several times. Do not read small differences between worker counts as real.
* Small queue (rows start empty), small fixed payload, no real send, no retries, no crashes.
  The exactly-once result applies to this no-crash run only; the library is at-least-once.
* Writers serialise on one lock, so more workers are not expected to add throughput. SQLite's
  busy handler is not a fair queue, which shows up as a long p99 tail under contention.
