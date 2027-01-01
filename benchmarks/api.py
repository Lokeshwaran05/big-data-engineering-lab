"""API tests: the REST connector, and the same pages fetched with many requests at once."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import httpx

from benchmarks.api_server import PAGE_SIZE
from benchmarks.batch import check, orders
from benchmarks.results import Results
from connectors import rest_connector
from connectors.spark import get_spark

PORT = 18099
URL = f"http://127.0.0.1:{PORT}"


@contextmanager
def _environment(name: str, value: str) -> Iterator[None]:
    previous = os.environ.get(name)
    os.environ[name] = value
    try:
        yield
    finally:
        if previous is None:
            del os.environ[name]
        else:
            os.environ[name] = previous


@contextmanager
def server(pages: int) -> Iterator[None]:
    """Run the test API in its own process and point the REST connector to it."""
    command = [sys.executable, "-m", "uvicorn", "benchmarks.api_server:app"]
    command += ["--port", str(PORT), "--log-level", "critical"]
    environment = os.environ | {"BENCHMARK_API_PAGES": str(pages)}
    process = subprocess.Popen(command, env=environment)
    try:
        for _ in range(60):
            try:
                httpx.get(URL, timeout=1)
                break
            except httpx.TransportError:
                time.sleep(0.5)
        else:
            raise TimeoutError("The test API did not start")
        with _environment("REST_BASE_URL", URL):
            yield
    finally:
        process.terminate()
        process.wait(10)


def fetch(pages: int, requests: int) -> int:
    """Fetch the pages with this many requests open at once, and count the records."""
    limits = httpx.Limits(max_connections=requests, max_keepalive_connections=requests)
    with (
        httpx.Client(base_url=URL, limits=limits, timeout=60) as client,
        ThreadPoolExecutor(requests) as pool,
    ):

        def page(number: int) -> int:
            return len(client.get("/records", params={"page": number}).raise_for_status().json())

        return sum(pool.map(page, range(1, pages + 1)))


def run(results: Results, sizes: list[int], parallel: tuple[int, ...] = (1, 8, 32, 128)) -> None:
    for records in sizes:
        pages = max(1, records // PAGE_SIZE)
        total = pages * PAGE_SIZE
        with server(pages):
            for requests in parallel:

                def read(requests: int = requests, pages: int = pages, total: int = total) -> None:
                    if fetch(pages, requests) != total:
                        raise RuntimeError("The API returned the wrong number of records")

                results.measure("api", "fetch pages", total, read, parallel=requests)


def connector(results: Results, sizes: list[int], parallel: tuple[int, ...] = (1, 8, 32)) -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    for records in sizes:
        pages = max(1, records // PAGE_SIZE)
        total = pages * PAGE_SIZE
        rows = orders(spark, total).cache()
        rows.count()
        with server(pages):

            def read(pages: int = pages, total: int = total) -> None:
                request = {"path": "records", "pagination": "page", "max_pages": pages + 1}
                result = check(rest_connector.rest_read(request))
                if result.row_count != total:
                    raise RuntimeError(f"Expected {total} records, got {result.row_count}")

            def write(rows=rows) -> None:
                request = {"path": "webhook", "batch_size": PAGE_SIZE}
                check(rest_connector.rest_write(request, df=rows))

            for requests in parallel:
                with _environment("REST_PARALLEL_REQUESTS", str(requests)):
                    results.measure("api", "REST connector read", total, read, parallel=requests)
            results.measure("api", "REST connector webhook", total, write)
        rows.unpersist()
