"""REST API connector: paginated reads and webhook-style writes."""

from __future__ import annotations

import contextlib
from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Literal

import httpx
from pydantic import Field, field_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import RestConnection
from connectors.http import Pace, auth_headers, dig, send
from connectors.spark import (
    DocumentOutput,
    ViewSource,
    iter_batches,
    json_safe,
    resolve_source,
    rows_result,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def check_path(path: str) -> str:
    """Keep requests, which carry the token, on the configured API."""
    if "://" in path or path.startswith("//") or "\\" in path or ".." in path.split("/"):
        raise ValueError("path must be relative to the configured base URL")
    return path


class RestReadInput(DocumentOutput):
    """Read records from an endpoint."""

    path: str = Field(description="Path below the configured base URL, e.g. /users.")
    params: dict[str, str | int | float | bool] = Field(
        default_factory=dict, description="Query parameters, e.g. filters."
    )
    records_path: str = Field(
        "", description="Where the list of records is, e.g. data.items. Empty if it is the body."
    )
    pagination: Literal["none", "page", "offset", "cursor", "link"] = Field(
        "none",
        description="page and offset count up, cursor sends a token from the previous response, "
        "link follows the Link header.",
    )
    page_param: str = Field(
        "page", description="Query parameter for the page number, offset or cursor."
    )
    first_page: int = Field(1, ge=0, description="Number of the first page, for page pagination.")
    size_param: str | None = Field(None, description="Query parameter for the page size.")
    page_size: int = Field(100, ge=1, le=10_000, description="Records per page.")
    cursor_path: str = Field(
        "next_cursor", description="Where the next cursor is in the response, e.g. meta.next."
    )
    max_pages: int = Field(1000, ge=1, le=100_000, description="Stop after this many requests.")

    _check_path = field_validator("path")(check_path)


class RestWriteInput(ViewSource):
    """Send a view to an endpoint."""

    path: str = Field(description="Path below the configured base URL.")
    method: Literal["POST", "PUT", "PATCH"] = "POST"
    batch_size: int = Field(
        100, ge=1, le=10_000, description="Rows per request. Each request body is a JSON list."
    )

    _check_path = field_validator("path")(check_path)


def _client() -> httpx.Client:
    settings = RestConnection.from_env()
    connections = settings.parallel_requests
    return httpx.Client(
        base_url=settings.base_url,
        headers=auth_headers(settings.secret("token")),
        timeout=settings.timeout,
        limits=httpx.Limits(max_connections=connections, max_keepalive_connections=connections),
    )


def _same_server(client: httpx.Client, url: str) -> str:
    """Refuse a next link that would send the token to another server."""
    target = client.base_url.join(url)
    base = client.base_url
    if (target.scheme, target.host, target.port) != (base.scheme, base.host, base.port):
        raise PermissionError(f"The next page is on another server: {target.host}")
    return str(target)


def _pace() -> Pace:
    settings = RestConnection.from_env()
    return Pace(settings.parallel_requests, settings.requests_per_second)


def _first_query(params: RestReadInput) -> dict[str, Any]:
    size = {params.size_param: params.page_size} if params.size_param else {}
    return {**params.params, **size}


def _records(body: Any, params: RestReadInput) -> list[Any]:
    records = dig(body, params.records_path)
    if isinstance(records, dict) and params.pagination == "none":
        records = [records]
    if not isinstance(records, list):
        raise ValueError(f"No list of records at records_path {params.records_path!r}")
    return records


def _numbered_pages(
    client: httpx.Client, pace: Pace, params: RestReadInput
) -> Iterator[tuple[list[Any], bool]]:
    """Fetch several pages at once, and give each one in order with whether more may follow."""

    def fetch(position: int) -> list[Any]:
        query = {**_first_query(params), params.page_param: position}
        return _records(send(client, "GET", params.path, pace=pace, params=query).json(), params)

    by_offset = params.pagination == "offset"
    position = 0 if by_offset else params.first_page
    step = 0 if by_offset else 1  # The first page shows how many records each offset page has.
    even = True
    waiting: deque[tuple[int, Future[list[Any]]]] = deque()
    with ThreadPoolExecutor(pace.parallel) as pool:
        try:
            for done in range(params.max_pages):
                # Starting slowly avoids many needless requests when there are few pages.
                ahead = min(pace.parallel, done + 1, params.max_pages - done) if even else 1
                while len(waiting) < ahead:
                    waiting.append((position, pool.submit(fetch, position)))
                    position += step
                start, page = waiting.popleft()
                records = page.result()
                yield records, bool(records)
                if not records:
                    return
                if by_offset and len(records) != step:
                    # Later pages would skip or repeat records, so continue from the real position.
                    even = step == 0
                    step = len(records)
                    position = start + step
                    for _, later in waiting:
                        later.cancel()
                    waiting.clear()
        finally:
            pace.close()
            pool.shutdown(wait=False, cancel_futures=True)


def _linked_pages(
    client: httpx.Client, pace: Pace, params: RestReadInput
) -> Iterator[tuple[list[Any], bool]]:
    """Fetch pages one by one, because each one says where the next one is."""
    url, query = params.path, _first_query(params)
    more = True
    for _ in range(params.max_pages):
        response = send(client, "GET", url, pace=pace, params=query)
        body = response.json()
        if params.pagination == "cursor":
            cursor = dig(body, params.cursor_path)
            more = cursor not in (None, "") and cursor != query.get(params.page_param)
            query[params.page_param] = cursor
        elif params.pagination == "link":
            link = response.links.get("next", {}).get("url")
            more = link is not None
            if more:
                url, query = _same_server(client, link), None
        else:
            more = False
        yield _records(body, params), more
        if not more:
            return


@connector_tool("rest_health_check")
def health_check() -> ConnectorResult:
    """Check that the REST API answers. Any response except a server error counts."""
    with _client() as client:
        response = client.get("")
    if response.status_code >= 500 or response.status_code == 401:
        response.raise_for_status()
    return success(http_status=response.status_code)


@connector_tool("rest_read", RestReadInput)
def rest_read(
    params: RestReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read records from a REST API into a Spark DataFrame, following pagination.

    Pages found by number or offset are fetched several at a time, up to the connection's
    limits. It waits and slows down when the API reports a rate limit. Use `explode` and
    `flatten` to turn nested JSON into table rows. `metadata.truncated` is true if `max_pages`
    stopped the read early.
    """
    with _client() as client:
        pace = _pace()
        if params.pagination in ("page", "offset"):
            pages = _numbered_pages(client, pace, params)
        else:
            pages = _linked_pages(client, pace, params)
        rows: list[dict[str, Any]] = []
        count, more = 0, True
        with contextlib.closing(pages):
            for records, more in pages:  # noqa: B007 - the last value is used below
                rows += [r if isinstance(r, dict) else {"value": r} for r in records]
                count += 1
    return rows_result(rows, params, spark, pages=count, truncated=more)


@connector_tool("rest_write", RestWriteInput)
def rest_write(
    params: RestWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Send the rows of a Spark temp view to a REST endpoint or webhook as JSON lists.

    If a request fails, the earlier ones have already been delivered.
    """
    df = resolve_source(params.source_view, df)
    count = requests = 0
    pace = _pace()
    with _client() as client:
        for rows in iter_batches(df, params.batch_size):
            body = [json_safe(row) for row in rows]
            send(client, params.method, params.path, pace=pace, json=body)
            count += len(rows)
            requests += 1
    return success(row_count=count, requests=requests)
