"""Tiny stdlib HTTP helper for connectors: JSON GET with a per-vendor rate limit.
Raises on any non-2xx or non-JSON response (connectors must never return
placeholder data)."""
from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


class Throttle:
    """At most one request per `min_interval` seconds, across threads."""

    def __init__(self, min_interval: float) -> None:
        self.min_interval = min_interval
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next:
                time.sleep(self._next - now)
            self._next = max(now, self._next) + self.min_interval


def get_json(url: str, params: dict | None = None, headers: dict | None = None,
             timeout: float = 30, throttle: Throttle | None = None):
    if params:
        url = f"{url}{'&' if '?' in url else '?'}{urllib.parse.urlencode(params)}"
    if throttle:
        throttle.wait()
    req = urllib.request.Request(url, headers={'Accept': 'application/json', **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read()[:300].decode('utf-8', 'replace')
        raise RuntimeError(f'HTTP {exc.code} from {url.split("?")[0]}: {detail}') from None
    except urllib.error.URLError as exc:
        raise RuntimeError(f'cannot reach {url.split("?")[0]}: {exc.reason}') from None
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        raise RuntimeError(f'non-JSON response from {url.split("?")[0]}: {body[:200]!r}') from None
