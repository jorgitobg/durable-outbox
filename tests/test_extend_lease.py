from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import pytest

from durable_outbox import Outbox, StaleReceiptError
from durable_outbox.outbox import MAX_LEASE_SECONDS, Claim
from durable_outbox.testing import ManualClock


def _claim(outbox: Outbox, lease: float = 30.0) -> Claim:
    outbox.enqueue("k", {"n": 1})
    claim = outbox.claim(lease_seconds=lease)
    assert claim is not None
    return claim


def test_extends_a_live_claim_so_a_slow_send_can_still_ack(
    outbox: Outbox, clock: ManualClock
) -> None:
    claim = _claim(outbox)  # expires at 1030
    clock.advance(20)
    assert outbox.extend_lease(claim.receipt, lease_seconds=30) == 1050.0
    clock.advance(25)  # past the original deadline, inside the extended one
    assert outbox.claim(lease_seconds=30) is None  # still leased, nobody else gets it
    outbox.ack(claim.receipt)
    item = outbox.get("k")
    assert item is not None and item.status == "done" and item.attempts == 1


def test_never_shortens_an_existing_lease(outbox: Outbox, clock: ManualClock) -> None:
    claim = _claim(outbox, lease=100)  # expires at 1100
    clock.advance(10)
    assert outbox.extend_lease(claim.receipt, lease_seconds=5) == 1100.0
    clock.advance(89)
    outbox.ack(claim.receipt)  # still valid at 1099


def test_keeps_receipt_attempts_and_status(outbox: Outbox, clock: ManualClock) -> None:
    claim = _claim(outbox)
    clock.advance(5)
    outbox.extend_lease(claim.receipt, lease_seconds=60)
    item = outbox.get("k")
    assert item is not None and item.status == "claimed" and item.attempts == claim.attempts
    outbox.ack(claim.receipt)  # same receipt still works


def test_can_be_extended_repeatedly(outbox: Outbox, clock: ManualClock) -> None:
    claim = _claim(outbox)
    for _ in range(3):
        clock.advance(25)
        outbox.extend_lease(claim.receipt, lease_seconds=30)
    outbox.ack(claim.receipt)


def test_rejects_an_expired_lease(outbox: Outbox, clock: ManualClock) -> None:
    claim = _claim(outbox)
    clock.advance(30)  # exactly at the deadline: expired
    with pytest.raises(StaleReceiptError):
        outbox.extend_lease(claim.receipt, lease_seconds=30)


def test_rejects_settled_superseded_and_unknown_receipts(
    outbox: Outbox, clock: ManualClock
) -> None:
    first = _claim(outbox)
    clock.advance(31)
    second = outbox.claim(lease_seconds=30)
    assert second is not None
    with pytest.raises(StaleReceiptError):  # superseded by a new claim
        outbox.extend_lease(first.receipt, lease_seconds=30)
    outbox.ack(second.receipt)
    with pytest.raises(StaleReceiptError):  # settled
        outbox.extend_lease(second.receipt, lease_seconds=30)
    with pytest.raises(StaleReceiptError):  # unknown
        outbox.extend_lease("0" * 48, lease_seconds=30)


def test_does_not_extend_after_nack(outbox: Outbox) -> None:
    claim = _claim(outbox)
    outbox.nack(claim.receipt, error="boom")
    with pytest.raises(StaleReceiptError):
        outbox.extend_lease(claim.receipt, lease_seconds=30)


@pytest.mark.parametrize(
    "bad", [0, -1, math.inf, math.nan, MAX_LEASE_SECONDS + 1, True, "30", None]
)
def test_lease_seconds_share_the_bounds_of_claim(outbox: Outbox, bad: object) -> None:
    claim = _claim(outbox)
    with pytest.raises(ValueError):
        outbox.extend_lease(claim.receipt, lease_seconds=bad)  # type: ignore[arg-type]
    outbox.ack(claim.receipt)  # a rejected call changed nothing


def test_receipt_must_be_a_non_empty_string(outbox: Outbox) -> None:
    with pytest.raises(ValueError):
        outbox.extend_lease("", lease_seconds=30)


def test_extension_is_visible_to_another_connection(
    db_path: Path, outbox: Outbox, clock: ManualClock
) -> None:
    claim = _claim(outbox)
    clock.advance(20)
    outbox.extend_lease(claim.receipt, lease_seconds=60)
    clock.advance(20)  # 1040: the original lease is over, the extended one is not
    with Outbox(db_path, clock=clock) as other:
        assert other.claim(lease_seconds=30) is None
        with pytest.raises(StaleReceiptError):
            other.ack("0" * 48)
    outbox.ack(claim.receipt)


def test_existing_database_format_is_unchanged(db_path: Path, outbox: Outbox) -> None:
    _claim(outbox)
    outbox.close()
    raw = sqlite3.connect(db_path)
    try:
        assert raw.execute("PRAGMA user_version").fetchone()[0] == 1
    finally:
        raw.close()
    with Outbox(db_path):
        pass
