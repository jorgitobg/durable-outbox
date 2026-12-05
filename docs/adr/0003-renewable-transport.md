# ADR 0003: handing the transport a `renew()` callback

Status: accepted.

## Context

`Outbox.extend_lease` (ADR 0002) lets slow work renew a live claim, but `deliver_next` gives the
transport only `(payload, key=...)`: the transport never sees the claim receipt, so the renewal was
unreachable from the delivery helper.

## Options

1. Pass the receipt to the transport. Rejected: makes ack/nack-by-hand part of the transport's normal surface.
2. Change `Transport` to take an extra argument. Rejected: breaks every existing transport.
3. A background heartbeat. Rejected again (hidden threads, see ADR 0002).
4. A separate opt-in function and protocol. Chosen.

## Decision

* `deliver_next` and the `Transport` protocol are unchanged.
* New `deliver_next_renewable(outbox, transport, *, lease_seconds)` with the `RenewableTransport`
  protocol: `transport(payload, /, *, key, renew)`, where `renew()` takes no argument and is bound
  to this claim.
* `renew()` runs `extend_lease(receipt, lease_seconds=<the original lease_seconds>)` and returns the
  new expiry. If the lease is gone it raises `StaleReceiptError`. No threads, no schema change.
* The transport decides when to call `renew()`. If it lets `StaleReceiptError` propagate the outcome
  is `failed_and_lease_lost`; if it swallows it and returns normally the ack is rejected and the
  outcome is `sent_but_ack_failed`. Other outcomes are as in `deliver_next`.

## Consequences

* The transport is trusted code. `renew` is a Python closure over the receipt, so a determined
  transport could still read it (e.g. via `__closure__`); the design only avoids handing the
  receipt out as an argument, it is not a sandbox.

* Slow sends can keep their lease without a larger up-front `lease_seconds`.
* Delivery stays **at-least-once**; a renewal that arrives after expiry is rejected and the item may
  already be claimed elsewhere. Receivers must remain idempotent.
