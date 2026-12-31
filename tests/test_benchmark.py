"""Smoke and failure-detection tests for ``benchmarks/throughput.py`` (tiny, no timing asserts)."""

from __future__ import annotations

import getpass
import os
import socket
import subprocess
import sys
from pathlib import Path

import pytest

import throughput

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "benchmarks" / "throughput.py"


def test_percentile_is_nearest_rank() -> None:
    values = list(range(1, 101))
    assert throughput.percentile(values, 50) == 50
    assert throughput.percentile(values, 99) == 99
    assert throughput.percentile([7], 99) == 7


def test_exactly_once_delivery_has_no_problems() -> None:
    assert throughput.verify(["a", "b"], ["b", "a"], {"done": 2}) == []


@pytest.mark.parametrize(
    ("delivered", "stats", "word"),
    [
        (["a"], {"done": 2}, "lost"),
        (["a", "b", "a"], {"done": 2}, "more than once"),
        (["a", "b", "z"], {"done": 2}, "unexpected"),
        (["a", "b"], {"done": 1, "claimed": 1}, "final state"),
    ],
)
def test_bad_delivery_is_reported(delivered: list[str], stats: dict[str, int], word: str) -> None:
    problems = throughput.verify(["a", "b"], delivered, stats)
    assert any(word in p for p in problems), problems


def test_filesystem_type_uses_the_longest_matching_mount() -> None:
    mountinfo = (
        "1 0 8:1 / / rw - ext4 /dev/x rw\n"
        "2 1 0:5 / /scratch rw shared:1 - tmpfs tmpfs rw\n"
        "3 1 8:2 / /with\\040space rw - xfs /dev/y rw\n"
    )
    assert throughput.filesystem_type(Path("/scratch/db"), mountinfo) == "tmpfs"
    assert throughput.filesystem_type(Path("/scratchy"), mountinfo) == "ext4"
    assert throughput.filesystem_type(Path("/with space/db"), mountinfo) == "xfs"


def test_smoke_run_writes_table_without_host_identity(tmp_path: Path) -> None:
    out = tmp_path / "results.md"
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            *("--items", "40", "--workers", "1,2", "--allow-memory-fs"),
            *("--db-dir", str(tmp_path), "--out", str(out)),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    report = out.read_text(encoding="utf-8")
    assert report in proc.stdout
    for fact in ("Python:", "SQLite:", "Filesystem:", "CPUs:"):
        assert fact in report
    rows = [line for line in report.splitlines() if line.startswith(("| 1 |", "| 2 |"))]
    assert len(rows) == 4  # enqueue and claim+ack for each worker count
    everything = report + proc.stdout + proc.stderr
    for private in (str(tmp_path), str(ROOT), str(Path.home()), socket.gethostname()):
        assert private not in everything
    assert f"/{getpass.getuser()}/" not in everything
    assert list(tmp_path.iterdir()) == [out]  # the throwaway databases are removed


@pytest.mark.parametrize("fault", ["lost", "duplicate"])
def test_run_exits_non_zero_and_writes_nothing_on_bad_delivery(
    fault: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    real = throughput.run_phase

    def faulty(phase: throughput.Phase, db: Path, shares: list[list[str]]) -> throughput.Samples:
        samples = real(phase, db, shares)
        if phase == "claim+ack":
            if fault == "lost":
                samples.keys.pop()
            else:
                samples.keys.append(samples.keys[0])
        return samples

    monkeypatch.setattr(throughput, "run_phase", faulty)
    out = tmp_path / "results.md"
    code = throughput.main(
        [
            *("--items", "10", "--workers", "2", "--allow-memory-fs"),
            *("--db-dir", str(tmp_path), "--out", str(out)),
        ]
    )
    assert code == 1
    assert "FAILED" in capsys.readouterr().err
    assert not out.exists()


def test_a_crashing_worker_fails_the_run_instead_of_hanging(tmp_path: Path) -> None:
    with pytest.raises(throughput.BenchmarkError, match="worker"):
        throughput.run_phase("claim+ack", tmp_path / "missing" / "x.sqlite3", [[], []])


def _always_tmpfs(path: Path, mountinfo: str | None = None) -> str:
    return "tmpfs"


def test_memory_filesystem_is_refused_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(throughput, "filesystem_type", _always_tmpfs)
    code = throughput.main(["--db-dir", str(tmp_path), "--out", str(tmp_path / "r.md")])
    assert code == 2
    assert "tmpfs" in capsys.readouterr().err
