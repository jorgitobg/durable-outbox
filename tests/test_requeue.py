from __future__ import annotations

import io
import json
import sqlite3
import threading
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import pytest

from durable_outbox import Outbox, StaleReceiptError
from durable_outbox.cli import main
from durable_outbox.testing import ManualClock


def _kill(box: Outbox, key: str, error: str = "boom") -> list[str]:
    """Enqueue ``key`` and fail it until dead; returns every receipt it was given."""
    box.enqueue(key, {"k": key})
    receipts: list[str] = []
    while True:
        claim = box.claim(lease_seconds=60)
        assert claim is not None and claim.key == key
        receipts.append(claim.receipt)
        if box.nack(claim.receipt, error=error).dead:
            return receipts


def _rows(path: Path) -> dict[str, tuple[object, ...]]:
    conn = sqlite3.connect(path)
    try:
        return {row[1]: row for row in conn.execute("SELECT * FROM outbox")}
    finally:
        conn.close()


@pytest.fixture
def mixed(db_path: Path, clock: ManualClock) -> Outbox:
    """Two dead rows plus one done, one claimed and one pending row."""
    box = Outbox(db_path, clock=clock, max_attempts=1)
    _kill(box, "dead-1")
    _kill(box, "dead-2")
    box.enqueue("done-1", 0)
    claim = box.claim(lease_seconds=60)
    assert claim is not None
    box.ack(claim.receipt)
    box.enqueue("claimed-1", 0)
    assert box.claim(lease_seconds=60) is not None
    box.enqueue("pending-1", 0)
    assert box.stats() == {"pending": 1, "claimed": 1, "done": 1, "dead": 2}
    return box


def test_dry_run_is_the_default_and_changes_nothing(mixed: Outbox, db_path: Path) -> None:
    before = _rows(db_path)
    assert mixed.requeue() == 2
    assert mixed.requeue(["dead-1", "done-1"]) == 1
    assert _rows(db_path) == before
    assert not mixed.in_transaction


@pytest.mark.parametrize(
    "keys", [None, ["dead-1", "dead-2", "done-1", "claimed-1", "pending-1", "nope"]]
)
def test_only_dead_rows_change(
    mixed: Outbox, db_path: Path, clock: ManualClock, keys: list[str] | None
) -> None:
    before = _rows(db_path)
    clock.advance(10)
    assert mixed.requeue(keys, dry_run=False) == 2
    after = _rows(db_path)
    assert after.keys() == before.keys()
    for key in ("done-1", "claimed-1", "pending-1"):
        assert after[key] == before[key]
    for key in ("dead-1", "dead-2"):
        item = mixed.get(key)
        assert item is not None
        assert (item.status, item.attempts, item.last_error) == ("pending", 0, "boom")
        assert after[key][5] == 1_010.0  # available_at: now
        assert after[key][6] == before[key][6]  # created_at kept
        assert after[key][7:9] == (None, None)  # no receipt, no lease
    assert not mixed.in_transaction


def test_selected_keys_only(mixed: Outbox) -> None:
    assert mixed.requeue(iter(["dead-2", "dead-2"]), dry_run=False) == 1
    assert [i.key for i in mixed.dead_letters()] == ["dead-1"]


def test_empty_selection_requeues_nothing(mixed: Outbox) -> None:
    assert mixed.requeue([], dry_run=False) == 0
    assert mixed.stats()["dead"] == 2


@pytest.mark.parametrize("bad", ["dead-1", b"dead-1", [""], [1], ["dead-1", None]])
def test_invalid_keys_rejected_without_changes(mixed: Outbox, bad: object) -> None:
    with pytest.raises(ValueError, match="key"):
        mixed.requeue(bad, dry_run=False)  # type: ignore[arg-type]
    assert mixed.stats()["dead"] == 2


def test_full_attempt_budget_again_and_dedupe_holds(db_path: Path, clock: ManualClock) -> None:
    with Outbox(db_path, clock=clock, max_attempts=3, base_delay=0) as box:
        first = _kill(box, "k")
        item_id = box.dead_letters()[0].item_id
        assert box.requeue(["k"], dry_run=False) == 1
        again = box.enqueue("k", {"k": "k"})
        assert (again.item_id, again.created) == (item_id, False)
        second = _kill(box, "k", error="again")
        assert len(first) == len(second) == 3
        assert len(set(first + second)) == 6
        item = box.get("k")
        assert item is not None
        assert (item.status, item.attempts, item.last_error) == ("dead", 3, "again")


@pytest.mark.parametrize("death", ["nack", "lease"])
def test_receipts_from_before_death_cannot_touch_the_requeued_item(
    db_path: Path, clock: ManualClock, death: str
) -> None:
    with Outbox(db_path, clock=clock, max_attempts=1) as box:
        if death == "nack":
            old = _kill(box, "k")[0]
        else:
            box.enqueue("k", {"k": "k"})
            claim = box.claim(lease_seconds=5)
            assert claim is not None
            old = claim.receipt
            clock.advance(6)
            assert box.recover_expired() == 1
        assert box.requeue(["k"], dry_run=False) == 1
        with pytest.raises(StaleReceiptError):
            box.ack(old)  # while pending
        live = box.claim(lease_seconds=60)
        assert live is not None
        assert live.attempts == 1  # same attempt number as before, different receipt
        assert live.receipt != old
        with pytest.raises(StaleReceiptError):
            box.ack(old)
        with pytest.raises(StaleReceiptError):
            box.nack(old, error="late")
        with pytest.raises(StaleReceiptError):
            box.extend_lease(old, lease_seconds=60)
        item = box.get("k")
        assert item is not None and item.status == "claimed"
        box.ack(live.receipt)


def _race(
    db_path: Path,
    clock: ManualClock,
    key: str,
    requeue: bool,
    barrier: threading.Barrier,
    requeued: list[int],
    receipts: list[str],
    errors: list[BaseException],
) -> None:
    try:
        with Outbox(db_path, clock=clock) as own:
            barrier.wait(timeout=10)
            if requeue:
                requeued.append(own.requeue([key], dry_run=False))
            claim = own.claim(lease_seconds=60)
            if claim is not None:
                receipts.append(claim.receipt)
    except BaseException as exc:
        errors.append(exc)


def test_concurrent_requeue_and_claim_give_one_live_receipt(
    db_path: Path, clock: ManualClock
) -> None:
    workers = 4
    with Outbox(db_path, clock=clock, max_attempts=1) as box:
        for round_no in range(20):
            key = f"k{round_no}"
            old = _kill(box, key)[0]
            barrier = threading.Barrier(workers * 2)
            requeued: list[int] = []
            receipts: list[str] = []
            errors: list[BaseException] = []
            shared = (barrier, requeued, receipts, errors)
            threads = [
                threading.Thread(target=_race, args=(db_path, clock, key, i < workers, *shared))
                for i in range(workers * 2)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            assert not errors
            assert sum(requeued) == 1
            assert len(receipts) == 1 and receipts[0] != old
            with pytest.raises(StaleReceiptError):
                box.ack(old)
            box.ack(receipts[0])


def _cli(*argv: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = main(list(argv))
    return code, out.getvalue(), err.getvalue()


@pytest.mark.parametrize("selector", [("--all",), ("--key", "a", "--key", "b")])
def test_cli_requeue_is_dry_run_without_execute(db_path: Path, selector: tuple[str, ...]) -> None:
    with Outbox(db_path, max_attempts=1) as box:
        _kill(box, "a")
        _kill(box, "b")
    argv = ("requeue", "--db", str(db_path), *selector)
    code, out, _ = _cli(*argv)
    assert code == 0 and json.loads(out) == {"dry_run": True, "matched": 2}
    with Outbox(db_path) as box:
        assert box.stats()["dead"] == 2
    code, out, _ = _cli(*argv, "--execute")
    assert code == 0 and json.loads(out) == {"dry_run": False, "matched": 2}
    with Outbox(db_path) as box:
        assert box.stats()["pending"] == 2


@pytest.mark.parametrize("selector", [(), ("--all", "--key", "a")])
def test_cli_requeue_requires_exactly_one_selector(
    db_path: Path, selector: tuple[str, ...]
) -> None:
    with pytest.raises(SystemExit):
        _cli("requeue", "--db", str(db_path), *selector, "--execute")


def test_cli_requeue_rejects_missing_database_and_empty_key(tmp_path: Path, db_path: Path) -> None:
    missing = tmp_path / "nope.sqlite3"
    code, _, err = _cli("requeue", "--db", str(missing), "--all")
    assert code == 2 and "does not exist" in err and not missing.exists()
    with Outbox(db_path):
        pass
    code, _, err = _cli("requeue", "--db", str(db_path), "--key", "")
    assert code == 2 and "key" in err
