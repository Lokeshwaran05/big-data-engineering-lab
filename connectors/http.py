"""HTTP behaviour shared by the REST and GraphQL connectors."""

from __future__ import annotations

import time
from typing import Any

import httpx

_MAX_ATTEMPTS = 5
_MAX_WAIT = 60.0


def auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"} if token else {}


def send(client: httpx.Client, method: str, url: str, **kwargs: Any) -> httpx.Response:
    """Send a request, waiting and retrying when the server says it is busy.

    Only 429 and 503 are retried, because they mean the request was not processed.
    """
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        response = client.request(method, url, **kwargs)
        if response.status_code not in (429, 503) or attempt == _MAX_ATTEMPTS:
            break
        try:
            wait = float(response.headers.get("Retry-After", ""))
        except ValueError:
            wait = 2.0 ** (attempt - 1)
        time.sleep(min(max(wait, 0), _MAX_WAIT))
    response.raise_for_status()
    return response


def dig(document: Any, path: str) -> Any:
    """Follow a dotted path such as ``data.items``. Returns None if a part is missing."""
    for part in filter(None, path.split(".")):
        if not isinstance(document, dict):
            return None
        document = document.get(part)
    return document
