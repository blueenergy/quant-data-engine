"""Small HTTP helpers for public sentiment source adapters.

These sources are public disclosure pages, not paid APIs.  Keep the client
polite: one request per second by default, a normal browser UA, bounded pages,
and no login/captcha bypass.
"""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, Optional

import requests

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)


class RateLimiter:
    """Thread-safe minimum-interval limiter."""

    def __init__(self, rate_per_sec: float = 1.0):
        self.interval = 1.0 / max(float(rate_per_sec), 0.1)
        self._lock = threading.Lock()
        self._last = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.time()
            delta = now - self._last
            if delta < self.interval:
                time.sleep(self.interval - delta)
            self._last = time.time()


def make_session(headers: Optional[Dict[str, str]] = None) -> requests.Session:
    """Create a session with a browser-like default User-Agent."""
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": DEFAULT_USER_AGENT,
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "zh-CN,zh;q=0.9",
        }
    )
    if headers:
        session.headers.update(headers)
    return session


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    retries: int = 2,
    timeout: float = 30.0,
    **kwargs: Any,
) -> requests.Response:
    """Run a request with a small retry/backoff loop."""
    last_error: Optional[BaseException] = None
    for attempt in range(retries + 1):
        try:
            response = session.request(method, url, timeout=timeout, **kwargs)
            response.raise_for_status()
            return response
        except Exception as exc:  # noqa: BLE001 - network errors vary by source
            last_error = exc
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"{method} {url} failed after {retries + 1} attempts: {last_error}")


__all__ = ["DEFAULT_USER_AGENT", "RateLimiter", "make_session", "request_with_retry"]
