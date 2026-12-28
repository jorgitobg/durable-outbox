"""Outbox rows written inside the application's own transaction."""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from durable_outbox import IdempotencyConflictError, Outbox


def _sql(db: Path, *statements: str) -> None:
    with closing(sqlite3.connect(db)) as conn, conn:
        for statement in statements:
            conn.execute(statement)


def test_foreign_tables_beside_the_outbox_are_tolerated(tmp_path: Path) -> None:
    db = tmp_path / "o.sqlite3"
    with Outbox(db) as box:
        box.enqueue("k", 1)
    _sql(db, "CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, ref TEXT UNIQUE)")
    with Outbox(db) as box:
        assert box.get("k") is not None


@pytest.mark.parametrize(
    "statement",
    [
        "DROP INDEX outbox_ready",
        "DROP TABLE outbox_config",
        "CREATE UNIQUE INDEX extra ON outbox (payload)",
        "CREATE TRIGGER t AFTER INSERT ON outbox BEGIN DELETE FROM outbox; END",
        "CREATE TABLE outbox_format (x)",
    ],
)
def test_partial_or_altered_outbox_objects_are_rejected(tmp_path: Path, statement: str) -> None:
    db = tmp_path / "o.sqlite3"
    with Outbox(db):
        pass
    _sql(db, "CREATE TABLE orders (x)", statement)
    with pytest.raises(ValueError, match="unsupported outbox database"):
        Outbox(db)


def _app_db(tmp_path: Path) -> Path:
    db = tmp_path / "app.sqlite3"
    _sql(db, "CREATE TABLE orders (ref TEXT PRIMARY KEY)", "PRAGMA user_version = 7")
    return db


def _pragma(db: Path, name: str) -> object:
    with closing(sqlite3.connect(db)) as conn:
        return conn.execute(f"PRAGMA {name}").fetchone()[0]


def test_initialize_adds_outbox_without_taking_over_the_database(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db, max_attempts=3)
    Outbox.initialize(db)  # already initialised: a no-op
    with Outbox(db) as box:
        assert box.max_attempts == 3
        assert box.enqueue("k", 1).created
    assert _pragma(db, "user_version") == 7
    assert _pragma(db, "journal_mode") == "delete"


def test_application_database_is_not_initialised_implicitly(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    before = db.read_bytes()
    with pytest.raises(ValueError, match="unsupported outbox database"):
        Outbox(db)
    assert db.read_bytes() == before


def test_initialize_never_creates_a_file(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="does not exist"):
        Outbox.initialize(tmp_path / "typo.sqlite3")
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE TABLE outbox (a)",
        "CREATE TABLE OUTBOX_CONFIG (a)",
        "CREATE TABLE outbox_format (a)",
        "CREATE INDEX outbox_ready ON orders (ref)",
    ],
)
def test_initialize_refuses_a_colliding_or_partial_schema(tmp_path: Path, statement: str) -> None:
    db = _app_db(tmp_path)
    _sql(db, statement)
    before = db.read_bytes()
    with pytest.raises(ValueError, match="unsupported outbox database"):
        Outbox.initialize(db)
    assert db.read_bytes() == before


def test_initialize_rejects_conflicting_stored_config(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db, max_attempts=3)
    with pytest.raises(ValueError, match="config mismatch"):
        Outbox.initialize(db, max_attempts=4)


def test_unknown_marker_version_is_rejected(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db)
    _sql(db, "UPDATE outbox_format SET version = 2")
    with pytest.raises(ValueError, match="format/version"):
        Outbox(db)


def _count(db: Path) -> tuple[int, int]:
    with closing(sqlite3.connect(db)) as conn:
        return (
            conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0],
        )


@pytest.mark.parametrize("journal", ["delete", "wal"])
def test_business_row_and_message_commit_or_roll_back_together(
    tmp_path: Path, journal: str
) -> None:
    db = _app_db(tmp_path)
    _sql(db, f"PRAGMA journal_mode = {journal}")
    Outbox.initialize(db)
    with Outbox(db) as box, closing(sqlite3.connect(db)) as app:
        app.execute("INSERT INTO orders VALUES ('a')")
        assert box.enqueue_in(app, "a", {"n": 1}).created
        assert app.in_transaction
        assert box.get("a") is None  # not visible before the caller commits
        app.rollback()
        assert _count(db) == (0, 0)
        with app:
            app.execute("INSERT INTO orders VALUES ('b')")
            first = box.enqueue_in(app, "b", {"n": 2})
        assert _count(db) == (1, 1)
        claim = box.claim(lease_seconds=30)
        assert claim is not None and claim.payload == {"n": 2}
        app.execute("BEGIN")
        again = box.enqueue_in(app, "b", {"n": 2})
        assert (again.item_id, again.created) == (first.item_id, False)
        with pytest.raises(IdempotencyConflictError):
            box.enqueue_in(app, "b", {"n": 3})
        assert app.in_transaction  # the caller decides what happens next
        app.rollback()


def test_enqueue_in_requires_an_open_transaction(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db)
    with Outbox(db) as box, closing(sqlite3.connect(db)) as app:
        with pytest.raises(ValueError, match="open transaction"):
            box.enqueue_in(app, "a", 1)
        assert _count(db) == (0, 0)


def test_enqueue_in_refuses_a_connection_to_another_database(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db)
    other = tmp_path / "other.sqlite3"
    with Outbox(other):
        pass
    with Outbox(db) as box, closing(sqlite3.connect(other)) as wrong:
        wrong.execute("BEGIN")
        with pytest.raises(ValueError, match="same database"):
            box.enqueue_in(wrong, "a", 1)


def test_enqueue_in_ignores_the_callers_row_and_text_factories(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    Outbox.initialize(db)
    with Outbox(db) as box, closing(sqlite3.connect(db)) as app:
        app.row_factory = lambda cursor, row: {"row": row}
        app.text_factory = bytes
        app.execute("BEGIN")
        first = box.enqueue_in(app, "a", "x")
        assert box.enqueue_in(app, "a", "x").item_id == first.item_id


_KILLED_WRITER = """
import os, sqlite3, sys
from durable_outbox import Outbox

db = sys.argv[1]
box = Outbox(db)
app = sqlite3.connect(db)
app.execute("PRAGMA cache_size = 1")  # spill uncommitted pages to disk before dying
app.execute("BEGIN")
for i in range(200):
    app.execute("INSERT INTO orders VALUES (?)", (str(i) + "x" * 2000,))
    box.enqueue_in(app, str(i), "y" * 2000)
print("written", flush=True)
os.kill(os.getpid(), 9)
"""


@pytest.mark.parametrize("journal", ["delete", "wal"])
def test_process_killed_before_commit_leaves_neither(tmp_path: Path, journal: str) -> None:
    db = _app_db(tmp_path)
    _sql(db, f"PRAGMA journal_mode = {journal}")
    Outbox.initialize(db)
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    proc = subprocess.run(
        [sys.executable, "-c", _KILLED_WRITER, str(db)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == -9 and proc.stdout == "written\n", proc.stderr
    with Outbox(db) as box:  # reopening must work straight after the crash
        assert box.stats()["pending"] == 0
    assert _count(db) == (0, 0)


def test_hot_journal_of_a_database_without_outbox_is_left_alone(tmp_path: Path) -> None:
    db = _app_db(tmp_path)
    script = (
        "import os, sqlite3, sys\n"
        "c = sqlite3.connect(sys.argv[1], isolation_level=None)\n"
        "c.execute('PRAGMA cache_size = 1'); c.execute('BEGIN')\n"
        "c.executemany('INSERT INTO orders VALUES (?)', "
        "[(str(i) + 'x' * 2000,) for i in range(200)])\n"
        "os.kill(os.getpid(), 9)\n"
    )
    subprocess.run([sys.executable, "-c", script, str(db)], timeout=60, check=False)
    journal = Path(f"{db}-journal")
    before = db.read_bytes(), journal.read_bytes()
    with pytest.raises((ValueError, sqlite3.OperationalError)):
        Outbox(db)
    assert (db.read_bytes(), journal.read_bytes()) == before


def test_trigger_named_like_an_outbox_index_is_rejected(tmp_path: Path) -> None:
    db = tmp_path / "o.sqlite3"
    with Outbox(db):
        pass
    with closing(sqlite3.connect(db)) as conn:
        query = "SELECT sql FROM sqlite_master WHERE name = 'outbox_ready'"
        index = conn.execute(query).fetchone()[0]
    _sql(
        db,
        "DROP INDEX outbox_ready",
        "CREATE TRIGGER outbox_ready AFTER INSERT ON outbox BEGIN DELETE FROM outbox; END",
        index,
    )
    with pytest.raises(ValueError, match="unsupported outbox database schema"):
        Outbox(db)


@pytest.mark.parametrize("encoding", ["UTF-16le", "UTF-16be"])
def test_enqueue_in_works_on_a_utf16_application_database(tmp_path: Path, encoding: str) -> None:
    db = tmp_path / "app.sqlite3"
    _sql(db, f"PRAGMA encoding = '{encoding}'", "CREATE TABLE orders (ref TEXT)")
    Outbox.initialize(db)
    with Outbox(db) as box, closing(sqlite3.connect(db)) as conn:
        with conn:
            conn.execute("INSERT INTO orders VALUES ('a')")
            box.enqueue_in(conn, "k", 1)
        assert box.get("k") is not None
