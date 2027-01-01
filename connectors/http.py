"""HTTP behaviour shared by the REST and GraphQL connectors."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import httpx

_MAX_ATTEMPTS = 5
_MAX_WAIT = 60.0


def auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


class Pace:
    """Limits how many requests are open at once and how many start per second.

    When the server says it is busy, every request waits and only half as many run at once.
    """

    def __init__(self, parallel: int = 1, per_second: float = 0) -> None:
        self.parallel = parallel
        self.attempts = _MAX_ATTEMPTS + parallel.bit_length() - 1  # Room for every halving.
        self._gap = 1 / per_second if per_second else 0.0
        self._open = 0
        self._next_start = 0.0
        self._slowed_at = 0.0
        self._closed = False
        self._changed = threading.Condition()

    @contextmanager
    def request(self) -> Iterator[float]:
        """Wait for permission to send a request. Gives the time at which it started."""
        with self._changed:
            while True:
                if self._closed:
                    raise RuntimeError("Reading has stopped")
                now = time.monotonic()
                if self._open >= self.parallel:
                    self._changed.wait()
                elif now < self._next_start:
                    self._changed.wait(self._next_start - now)
                else:
                    break
            self._open += 1
            self._next_start = now + self._gap
        try:
            yield now
        finally:
            with self._changed:
                self._open -= 1
                self._changed.notify_all()

    def slow_down(self, started: float, wait: float) -> None:
        with self._changed:
            now = time.monotonic()
            self._next_start = max(self._next_start, now + wait)
            if started >= self._slowed_at:  # Requests rejected together count once.
                self.parallel = max(1, self.parallel // 2)
                self._slowed_at = now

    def close(self) -> None:
        """Stop requests that are still waiting."""
        with self._changed:
            self._closed = True
            self._changed.notify_all()


def send(
    client: httpx.Client, method: str, url: str, *, pace: Pace | None = None, **kwargs: Any
) -> httpx.Response:
    """Send a request, waiting and retrying when the server says it is busy.

    Only 429 and 503 are retried, because they mean the request was not processed.
    """
    pace = pace or Pace()
    for attempt in range(1, pace.attempts + 1):
        with pace.request() as started:
            response = client.request(method, url, **kwargs)
            if response.status_code not in (429, 503) or attempt == pace.attempts:
                break
            try:
                wait = float(response.headers.get("Retry-After", ""))
            except ValueError:
                wait = 2.0 ** (attempt - 1)
            pace.slow_down(started, min(max(wait, 0), _MAX_WAIT))
    response.raise_for_status()
    return response


def dig(document: Any, path: str) -> Any:
    """Follow a dotted path such as ``data.items``. Returns None if a part is missing."""
    for part in filter(None, path.split(".")):
        if not isinstance(document, dict):
            return None
        document = document.get(part)
    return document
