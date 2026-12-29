"""HTTP webhook transport for ``delivery.deliver_next`` (stdlib ``urllib``).

POSTs the payload as JSON with the item key in ``Idempotency-Key``. Delivery stays
at-least-once: the receiver must deduplicate on that header.
"""

from __future__ import annotations

import ipaddress
import json
import math
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

# No userinfo, percent-escapes or backslashes: parsers disagree about which host those name.
_NETLOC = re.compile(r"(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+)(:[0-9]{1,5})?")
_VISIBLE_URL = re.compile(r"[!-~]+")
# Printable ASCII, no leading/trailing space (receivers strip it, so keys could collide).
_KEY = re.compile(r"[!-~](?:[ -~]*[!-~])?")


class WebhookError(Exception):
    """Delivery failed. Carries no URL or response body; ``status`` is the HTTP code, if any."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    # "Not handled" makes urllib raise HTTPError for the 3xx without looking at Location.
    def _refuse(self, *args: object) -> None:
        return None

    http_error_301 = http_error_302 = http_error_303 = _refuse  # pyright: ignore
    http_error_307 = http_error_308 = _refuse  # pyright: ignore


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _url_allowed(url: str) -> bool:
    if not _VISIBLE_URL.fullmatch(url):
        return False
    try:
        parts = urllib.parse.urlsplit(url)
        _ = parts.port  # raises ValueError when out of range
    except ValueError:
        return False
    if not _NETLOC.fullmatch(parts.netloc):
        return False
    return parts.scheme == "https" or (
        parts.scheme == "http" and _is_loopback(parts.hostname or "")
    )


class WebhookTransport:
    """``transport(payload, key=...)``: returns on 2xx, raises ``WebhookError`` otherwise.

    ``timeout`` bounds each socket operation in seconds, not the whole request.
    Invalid URL, timeout or key raise ``ValueError``.
    """

    def __init__(self, url: str, *, timeout: float = 10.0) -> None:
        if not _url_allowed(url):
            # The URL is not echoed: it may hold a token.
            raise ValueError("webhook URL must be https (http only to loopback), without userinfo")
        if type(timeout) not in (int, float) or (
            type(timeout) is float and not math.isfinite(timeout)
        ):
            raise ValueError("timeout must be a finite number of seconds")
        if not 0 < timeout <= 3600:
            raise ValueError("timeout must be in (0, 3600] seconds")
        self._url = url
        self._timeout = timeout
        # ProxyHandler({}) replaces the default handler that reads *_proxy variables.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)

    def __call__(self, payload: Any, /, *, key: str) -> None:
        if not _KEY.fullmatch(key):
            raise ValueError("key cannot be sent as Idempotency-Key: need printable ASCII")
        request = urllib.request.Request(
            self._url,
            data=json.dumps(payload, allow_nan=False).encode("ascii"),
            headers={"Content-Type": "application/json", "Idempotency-Key": key},
            method="POST",
        )
        failure: WebhookError
        try:
            with self._opener.open(request, timeout=self._timeout):
                return
        except urllib.error.HTTPError as exc:
            exc.close()
            failure = WebhookError(f"webhook returned HTTP {exc.code}", exc.code)
        except Exception as exc:
            reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
            failure = WebhookError(f"webhook request failed: {type(reason).__name__}")
        # Raised outside the handler so the original (which holds the URL) is not chained.
        raise failure
