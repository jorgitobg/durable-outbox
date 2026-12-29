# ADR 0005: explicit requeue of dead letters

Status: accepted.

## Context

A `dead` row keeps its key, so enqueueing the same key returns `created=False` and the work is
never retried. The only way out was to purge the row, which forgets the key and the error.

## Options

1. Let `enqueue` revive dead rows. Rejected: a routine duplicate enqueue would silently repeat
   work that had been given up on.
2. Purge, then enqueue again. Rejected: loses the history and opens a window without dedupe.
3. An explicit redrive operation on the existing row. Chosen.

## Decision

`Outbox.requeue(keys=None, *, dry_run=True)` and CLI `requeue`:

* Only `dead` rows change; other statuses and unknown keys are ignored and not counted.
* `dry_run` defaults to `True`. The CLI needs `--execute`, and either `--key` (repeatable) or
  `--all`, so redriving everything is always spelled out.
* The row becomes `pending`, ready now, with `attempts = 0`: the full `max_attempts` again.
* `last_error` is kept until a later failure overwrites it. No schema change.
* One `BEGIN IMMEDIATE` transaction, so a concurrent claim sees the row as dead or as pending.
  Each claim draws a new random receipt, so resetting `attempts` cannot revive an old one.

## Consequences

* **Side effects can repeat.** A dead item may have partly or fully succeeded remotely.
  Requeueing a non-idempotent effect performs it again.
* `attempts` no longer counts claims over the item's whole life, and requeues are not recorded.
* `created_at` is unchanged: if a requeued item settles again, `purge` still ages it from the
  original enqueue.
