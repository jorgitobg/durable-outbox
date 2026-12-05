from __future__ import annotations

from collections.abc import Callable

import pytest

from durable_outbox import Outbox, StaleReceiptError
from durable_outbox.delivery import deliver_next, deliver_next_renewable
from durable_outbox.testing import FakeTransport, ManualClock


def test_legacy_transport_still_works_unchanged(outbox: Outbox) -> None:
    outbox.enqueue("k", 1)
    t = FakeTransport()
    result = deliver_next(outbox, t, lease_seconds=30)
    assert result is not None and result.outcome == "delivered"
    assert t.sent == [("k", 1)]


def test_renewable_empty_returns_none(outbox: Outbox) -> None:
    def send(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        raise AssertionError("not called")

    assert deliver_next_renewable(outbox, send, lease_seconds=30) is None


def test_renew_lets_a_slow_send_ack(outbox: Outbox, clock: ManualClock) -> None:
    outbox.enqueue("k", 1)
    expiries: list[float] = []

    def slow(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        clock.advance(20)
        expiries.append(renew())  # lease now runs until t+20+30
        clock.advance(20)  # 40s total: past the original 30s lease
        expiries.append(renew())

    start = clock()
    result = deliver_next_renewable(outbox, slow, lease_seconds=30)
    assert result is not None and result.outcome == "delivered"
    assert expiries == [start + 50, start + 70]
    item = outbox.get("k")
    assert item is not None and item.status == "done"


def test_renew_receives_no_receipt_argument_and_send_is_outside_transaction(
    outbox: Outbox,
) -> None:
    outbox.enqueue("k", 1)
    seen: list[bool] = []

    def send(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        seen.append(outbox.in_transaction)
        renew()

    deliver_next_renewable(outbox, send, lease_seconds=30)
    assert seen == [False]


def test_renew_after_expiry_raises_and_outcome_reports_loss(
    outbox: Outbox, clock: ManualClock
) -> None:
    outbox.enqueue("k", 1)
    raised: list[bool] = []

    def too_slow(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        clock.advance(31)
        try:
            renew()
        except StaleReceiptError:
            raised.append(True)
            raise

    result = deliver_next_renewable(outbox, too_slow, lease_seconds=30)
    assert raised == [True]
    assert result is not None and result.outcome == "failed_and_lease_lost"


def test_swallowed_stale_renew_still_reports_ack_failure(
    outbox: Outbox, clock: ManualClock
) -> None:
    outbox.enqueue("k", 1)

    def swallow(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        clock.advance(31)
        with pytest.raises(StaleReceiptError):
            renew()

    result = deliver_next_renewable(outbox, swallow, lease_seconds=30)
    assert result is not None and result.outcome == "sent_but_ack_failed"


def test_renewable_failure_nacks_like_legacy(outbox: Outbox) -> None:
    outbox.enqueue("k", 1)

    def boom(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        raise RuntimeError("nope")

    result = deliver_next_renewable(outbox, boom, lease_seconds=30)
    assert result is not None and result.outcome == "retry"
    item = outbox.get("k")
    assert item is not None and item.last_error is not None and "nope" in item.last_error


def test_renew_is_bound_to_its_own_claim(outbox: Outbox, clock: ManualClock) -> None:
    outbox.enqueue("a", 1)
    outbox.enqueue("b", 2)
    renews: dict[str, Callable[[], float]] = {}

    def grab(_p: object, *, key: str, renew: Callable[[], float]) -> None:
        renews[key] = renew

    deliver_next_renewable(outbox, grab, lease_seconds=30)
    # "a" is done, so its renew is now stale; "b" untouched by it.
    with pytest.raises(StaleReceiptError):
        renews["a"]()
    item = outbox.get("b")
    assert item is not None and item.status == "pending"
