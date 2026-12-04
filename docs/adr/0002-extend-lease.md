# ADR 0002: renewing a live lease with `extend_lease`

Status: accepted.

## Context

A claim holds a fixed lease. If a send outlasts it, `ack` is rejected (`sent_but_ack_failed`) and
the item is delivered again; `deliver_next` already reports `failed_and_lease_lost` for the failure
case. The only mitigation was choosing a larger `lease_seconds` up front, which also delays
recovery of genuinely abandoned work.

## Options

1. A background heartbeat thread or daemon. Rejected: hidden concurrency, and the library is
   deliberately passive (the CLI is not a daemon).
2. A schema change (e.g. a heartbeat column). Rejected: `_validate_format` rejects schema drift and
   there is no migration path.
3. An explicit `Outbox.extend_lease(receipt, *, lease_seconds)` the caller invokes while working.
   Chosen: no schema change, same one-`BEGIN IMMEDIATE`-transaction pattern as `ack`.

## Decision

* Only a currently `claimed`, unexpired claim whose receipt matches can be extended; anything else
  (unknown, settled, superseded, expired - exactly at the deadline counts as expired) raises
  `StaleReceiptError`.
* `lease_seconds` has the same bounds as `claim` (finite, `0 < x <= 7 days`; bool and non-numbers
  rejected) and must produce a future expiry.
* The new expiry is `max(current, now + lease_seconds)` and is returned. A lease is never shortened;
  asking for less than what remains is a harmless no-op that returns the current expiry.
* Receipt, attempts, status and every other column stay unchanged. One `BEGIN IMMEDIATE`
  transaction, like `ack`/`nack`.
* No CLI subcommand: the CLI processes one item per invocation and cannot hold a lease while work
  runs, so a subcommand would not help.

## Consequences

* Slow work can renew while it runs and avoid most duplicate sends. If the renewal itself arrives
  after expiry (stall, crash) the receipt is stale and the item may already be reclaimed.
* Delivery stays **at-least-once**. Extension is not exactly-once and consumers must stay
  idempotent.
* The clock is trusted as before; a backwards wall-clock jump can still stretch a lease.
