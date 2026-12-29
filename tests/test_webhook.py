"""WebhookTransport against real loopback HTTP servers. No external network."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import traceback
import urllib.request
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from durable_outbox import Outbox
from durable_outbox.delivery import deliver_next
from durable_outbox.testing import ManualClock
from durable_outbox.webhook import WebhookError, WebhookTransport


@dataclass
class Seen:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes


@dataclass
class Server:
    url: str = ""
    requests: list[Seen] = field(default_factory=list[Seen])
    statuses: list[int] = field(default_factory=list[int])  # consumed in order, then 200
    location: str | None = None
    hang: threading.Event | None = None  # if set, the next request is not answered until set()


@contextmanager
def serving() -> Generator[Server]:
    state = Server()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            headers = {k.lower(): v for k, v in self.headers.items()}
            state.requests.append(Seen(self.command, self.path, headers, body))
            hang, state.hang = state.hang, None
            if hang is not None:
                hang.wait(10)
                return
            self.send_response(state.statuses.pop(0) if state.statuses else 200)
            if state.location:
                self.send_header("Location", state.location)
            self.send_header("Content-Length", "11")
            self.end_headers()
            self.wfile.write(b"SECRET-BODY")

        do_GET = do_POST

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,))
    thread.start()
    state.url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@contextmanager
def outbox(tmp_path: Path) -> Generator[tuple[Outbox, ManualClock, Callable[[], str]]]:
    clock = ManualClock(1_000.0)
    with Outbox(tmp_path / "o.sqlite3", clock=clock, base_delay=2.0, max_delay=30.0) as box:
        box.enqueue("order-1", {"b": 2, "a": "\u00e9"})

        def error() -> str:
            item = box.get("order-1")
            assert item is not None
            return item.last_error or ""

        yield box, clock, error


def test_2xx_posts_json_with_idempotency_key_and_acks(tmp_path: Path) -> None:
    with serving() as srv, outbox(tmp_path) as (box, _clock, _error):
        srv.statuses = [204]
        result = deliver_next(box, WebhookTransport(srv.url + "/hook"), lease_seconds=30)
        assert result is not None and result.outcome == "delivered"
        (req,) = srv.requests
        assert (req.method, req.path) == ("POST", "/hook")
        assert req.headers["idempotency-key"] == "order-1"
        assert req.headers["content-type"] == "application/json"
        assert json.loads(req.body) == {"a": "\u00e9", "b": 2}


def test_500_is_retried_with_backoff_then_delivered(tmp_path: Path) -> None:
    with serving() as srv, outbox(tmp_path) as (box, clock, error):
        srv.statuses = [500, 500]
        send = WebhookTransport(srv.url)
        for delay in (2.0, 4.0):
            result = deliver_next(box, send, lease_seconds=30)
            assert result is not None and result.outcome == "retry"
            assert error() == "WebhookError: webhook returned HTTP 500"
            clock.advance(delay - 0.5)
            assert deliver_next(box, send, lease_seconds=30) is None
            clock.advance(0.5)
        result = deliver_next(box, send, lease_seconds=30)
        assert result is not None and result.outcome == "delivered"
        assert [r.headers["idempotency-key"] for r in srv.requests] == ["order-1"] * 3


def test_timeout_is_retried(tmp_path: Path) -> None:
    release = threading.Event()
    with serving() as srv, outbox(tmp_path) as (box, clock, error):
        srv.hang = release
        send = WebhookTransport(srv.url, timeout=0.3)
        try:
            result = deliver_next(box, send, lease_seconds=30)
        finally:
            release.set()
        assert result is not None and result.outcome == "retry"
        assert "TimeoutError" in error()
        clock.advance(2)
        result = deliver_next(box, send, lease_seconds=30)
        assert result is not None and result.outcome == "delivered"
        assert len(srv.requests) == 2


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_redirect_is_refused_and_target_gets_nothing(tmp_path: Path, status: int) -> None:
    with serving() as target, serving() as srv, outbox(tmp_path) as (box, _clock, error):
        srv.statuses = [status]
        srv.location = target.url + "/stolen"
        result = deliver_next(box, WebhookTransport(srv.url), lease_seconds=30)
        assert result is not None and result.outcome == "retry"
        assert error() == f"WebhookError: webhook returned HTTP {status}"
        assert target.requests == []
        assert len(srv.requests) == 1


def test_environment_proxies_are_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    with serving() as proxy, serving() as srv:
        for name in ("http_proxy", "HTTP_PROXY", "https_proxy", "HTTPS_PROXY", "ALL_PROXY"):
            monkeypatch.setenv(name, proxy.url)
        monkeypatch.delenv("no_proxy", raising=False)
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("REQUEST_METHOD", raising=False)
        monkeypatch.setattr(urllib.request, "_opener", None, raising=False)
        WebhookTransport(srv.url)({}, key="k")
        assert proxy.requests == []
        assert len(srv.requests) == 1


@pytest.mark.parametrize("statuses", [[404], [302], []])
def test_errors_carry_no_url_secrets_or_response_body(statuses: list[int]) -> None:
    with serving() as srv:
        srv.statuses = list(statuses)
        base = srv.url if statuses else "http://127.0.0.1:1"  # port 1: connection refused
        url = base + "/hook/PATH-TOKEN?sig=QUERY-TOKEN"
        srv.location = url
        send = WebhookTransport(url)
        with pytest.raises(WebhookError) as caught:
            send({}, key="k")
    exc = caught.value
    shown = str(exc) + repr(exc) + repr(vars(exc)) + repr(send)
    for secret in ("PATH-TOKEN", "QUERY-TOKEN", "SECRET-BODY", "127.0.0.1"):
        assert secret not in shown
    trace = "".join(traceback.format_exception(exc))
    for secret in ("?sig=", "/hook/", "HTTPError", "URLError"):
        assert secret not in trace
    assert exc.__cause__ is None and exc.__context__ is None
    assert exc.status == (statuses[0] if statuses else None)


@pytest.mark.parametrize(
    "url",
    [
        "http://example.test/hook",
        "http://10.0.0.1/hook",
        "http://127.0.0.1.example.test/hook",
        "http://127.0.0.1@example.test/hook",
        "http://127.0.0.1\\@example.test/hook",
        "http://%6cocalhost/hook",
        "https://user:TOKEN@example.test/hook",
        "https://example.test:99999/hook",
        "https://example.test/a b",
        "https://example.test/\r\nX: y",
        "https://[TOKEN/hook",
        "ftp://example.test/hook",
        "file:///etc/hostname",
        "https:///hook",
        "",
    ],
)
def test_unsafe_url_is_rejected_without_echoing_it(url: str) -> None:
    with pytest.raises(ValueError) as caught:
        WebhookTransport(url)
    assert "TOKEN" not in str(caught.value)
    assert "example" not in str(caught.value)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.test/hook?sig=x",
        "HTTPS://example.test:8443",
        "http://localhost:8000/h",
        "http://127.9.9.9/h",
        "http://[::1]:8000/h",
    ],
)
def test_https_or_loopback_url_is_accepted(url: str) -> None:
    WebhookTransport(url)


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan"), 1e30, 10**400, True, None])
def test_timeout_must_be_finite_and_positive(timeout: Any) -> None:
    with pytest.raises(ValueError):
        WebhookTransport("https://example.test", timeout=timeout)


@pytest.mark.parametrize(
    "key", ["a\r\nX-Evil: 1", "a\nb", "a\r\n b", "a\x00", "a\tb", "", " a", "a ", "caf\u00e9"]
)
def test_key_that_cannot_be_a_header_is_rejected_before_sending(key: str) -> None:
    with serving() as srv:
        with pytest.raises(ValueError, match="Idempotency-Key"):
            WebhookTransport(srv.url)({}, key=key)
        assert srv.requests == []


def test_demo_shows_redelivery_ignored_by_receiver() -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "durable_outbox.webhook_demo"],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parent.parent / "src")},
    )
    assert "first delivery: sent_but_ack_failed" in proc.stdout
    assert "duplicate ignored" in proc.stdout
    assert "redelivery: delivered" in proc.stdout
    assert "receiver got 2 requests, applied 1" in proc.stdout
    assert proc.stderr == ""
