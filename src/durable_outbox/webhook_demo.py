"""Loopback webhook demo: a redelivery is ignored by a deduplicating receiver.

Run with ``python -m durable_outbox.webhook_demo``. Synthetic data, manual clock, a local
receiver on 127.0.0.1 and a throwaway database. The receiver's memory of keys is in-process
only; a real one must persist it together with the side effect.
"""

from __future__ import annotations

import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

from .delivery import deliver_next
from .outbox import Outbox
from .testing import ManualClock
from .webhook import WebhookTransport


def run_demo() -> list[str]:
    out = ["SYNTHETIC WEBHOOK DEMO (loopback receiver, manual clock)"]
    applied: set[str] = set()
    requests: list[str] = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            key = self.headers.get("Idempotency-Key", "")
            requests.append(key)
            if key in applied:
                out.append(f"receiver: {key}: duplicate ignored")
            else:
                applied.add(key)
                out.append(f"receiver: {key}: applied")
            self.send_response(204)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    clock = ManualClock(1_000.0)
    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            send = WebhookTransport(f"http://127.0.0.1:{server.server_address[1]}/", timeout=5)

            def send_then_lease_expires(payload: Any, /, *, key: str) -> None:
                send(payload, key=key)
                clock.advance(31)  # simulates a crash or stall before the ack

            with (
                tempfile.TemporaryDirectory(prefix="durable-outbox-webhook-") as tmp,
                Outbox(Path(tmp) / "demo.sqlite3", clock=clock) as box,
            ):
                box.enqueue("invoice-001", {"amount": 10})
                first = deliver_next(box, send_then_lease_expires, lease_seconds=30)
                assert first is not None
                out.append(f"first delivery: {first.outcome}")
                again = deliver_next(box, send, lease_seconds=30)
                assert again is not None
                out.append(f"redelivery: {again.outcome}")
        finally:
            server.shutdown()
            thread.join()
    out.append(f"receiver got {len(requests)} requests, applied {len(applied)}")
    return out


def main() -> None:
    print("\n".join(run_demo()))


if __name__ == "__main__":
    main()
