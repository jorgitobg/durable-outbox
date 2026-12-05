"""Claim -> send -> ack/nack glue. The send happens with no database transaction open."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from .errors import StaleReceiptError
from .outbox import Outbox


class Transport(Protocol):
    def __call__(self, payload: Any, /, *, key: str) -> None: ...


class RenewableTransport(Protocol):
    """Opt-in transport shape: also receives ``renew()`` bound to the current claim."""

    def __call__(self, payload: Any, /, *, key: str, renew: Callable[[], float]) -> None: ...


def _error_message(exc: Exception) -> str:
    try:
        detail = str(exc)
    except Exception:
        try:
            detail = repr(exc)
        except Exception:
            detail = "<unprintable exception>"
    return f"{type(exc).__name__}: {detail}".encode("utf-8", errors="replace").decode("utf-8")


DeliveryOutcome = Literal[
    "delivered", "retry", "dead", "sent_but_ack_failed", "failed_and_lease_lost"
]


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    key: str
    outcome: DeliveryOutcome


def _deliver(
    outbox: Outbox,
    send: Callable[[Any, str, str], None],
    lease_seconds: float,
) -> DeliveryResult | None:
    claim = outbox.claim(lease_seconds=lease_seconds)
    if claim is None:
        return None
    try:
        send(claim.payload, claim.key, claim.receipt)
    except Exception as exc:
        message = _error_message(exc)
        try:
            nack = outbox.nack(claim.receipt, error=message)
        except StaleReceiptError:
            return DeliveryResult(claim.key, "failed_and_lease_lost")
        return DeliveryResult(claim.key, "dead" if nack.dead else "retry")
    try:
        outbox.ack(claim.receipt)
    except StaleReceiptError:
        return DeliveryResult(claim.key, "sent_but_ack_failed")
    return DeliveryResult(claim.key, "delivered")


def deliver_next(
    outbox: Outbox, transport: Transport, *, lease_seconds: float
) -> DeliveryResult | None:
    """Claim one ready item and hand it to ``transport``.

    Delivery is at-least-once. If ``transport`` succeeds but the ack is rejected (lease expired,
    process crash between the two steps), the item will be delivered again; receivers must be
    idempotent (the item ``key`` is a suitable idempotency key).
    """
    return _deliver(
        outbox, lambda payload, key, _receipt: transport(payload, key=key), lease_seconds
    )


def deliver_next_renewable(
    outbox: Outbox, transport: RenewableTransport, *, lease_seconds: float
) -> DeliveryResult | None:
    """Like ``deliver_next``, but the transport also gets ``renew()`` for its own claim.

    ``renew()`` calls ``Outbox.extend_lease`` with the original ``lease_seconds`` and returns the
    new expiry; it raises ``StaleReceiptError`` if the lease is already gone. The caller decides
    when to call it (no background thread). Still at-least-once: a renewal can arrive too late.
    """

    def send(payload: Any, key: str, receipt: str) -> None:
        def renew() -> float:
            return outbox.extend_lease(receipt, lease_seconds=lease_seconds)

        transport(payload, key=key, renew=renew)

    return _deliver(outbox, send, lease_seconds)
