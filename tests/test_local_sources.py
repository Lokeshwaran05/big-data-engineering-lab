"""Sources that can run inside the test process, without containers."""

import datetime
import decimal
import socket
import sys
import threading
import time
import uuid

import httpx
import pytest

from connectors import (
    dlt_connector,
    filesystem_connector,
    flight_connector,
    graphql_connector,
    kafka_connector,
    meltano_connector,
    mongodb_connector,
    rest_connector,
)
from connectors.cassandra_connector import split_tokens
from connectors.spark import rows_to_df

GRAPHQL_USERS = """
query Users($after: String) {
  users(after: $after) { edges { node { id name } } pageInfo { hasNextPage endCursor } }
}
"""


@pytest.fixture(scope="module")
def api(environment):
    import uvicorn

    from mock_services.api import app

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.05)
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("REST_BASE_URL", f"http://127.0.0.1:{port}")
        patch.setenv("GRAPHQL_URL", f"http://127.0.0.1:{port}/graphql")
        patch.setenv("REST_TOKEN", "api-test-token")
        yield app
    server.should_exit = True
    thread.join()


@pytest.fixture(scope="module")
def flight_server(environment):
    from mock_services.flight_server import MemoryFlightServer

    server = MemoryFlightServer("grpc://127.0.0.1:0")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("FLIGHT_URI", f"grpc://127.0.0.1:{server.port}")
        yield
    server.shutdown()


# --- REST ---------------------------------------------------------------------------------


def test_rest_health_check(api):
    assert rest_connector.health_check().metadata["http_status"] == 200


@pytest.mark.parametrize(
    "arguments",
    [
        {
            "path": "/users/page",
            "pagination": "page",
            "size_param": "size",
            "records_path": "data.items",
        },
        {
            "path": "/users/offset",
            "pagination": "offset",
            "page_param": "offset",
            "size_param": "limit",
            "page_size": 7,
        },
        {
            "path": "/users/cursor",
            "pagination": "cursor",
            "page_param": "cursor",
            "records_path": "items",
        },
        {"path": "/users/link", "pagination": "link"},
    ],
    ids=["page", "offset", "cursor", "link"],
)
def test_rest_pagination(api, spark, arguments):
    result = rest_connector.rest_read(arguments)
    assert result.ok, result.metadata
    assert result.row_count == 25
    assert result.metadata["truncated"] is False
    assert sorted(row.id for row in result.spark_df.collect()) == list(range(1, 26))


def test_rest_flatten_and_explode(api, spark):
    result = rest_connector.rest_read(
        {"path": "/users/offset", "flatten": True, "explode": "tags", "preview_rows": 1}
    )
    assert result.ok, result.metadata
    assert set(result.spark_df.columns) == {"id", "name", "address_city", "tags"}
    assert result.spark_df.count() == 20


def test_rest_reports_truncation(api, spark):
    result = rest_connector.rest_read({"path": "/users/link", "pagination": "link", "max_pages": 1})
    assert result.row_count == 10 and result.metadata["truncated"] is True


def test_rest_waits_for_rate_limit(api, spark):
    assert rest_connector.rest_read({"path": "/limited"}).row_count == 1


class PagedApi:
    """An in-memory API that rejects requests over its limit of open ones."""

    def __init__(self, monkeypatch, limit=100, sizes=(), **settings):
        self.limit, self.sizes = limit, sizes
        self.open = self.most_open = self.rejected = 0
        self.started, self.lock = [], threading.Lock()
        for name, value in settings.items():
            monkeypatch.setenv(f"REST_{name}", str(value))
        transport = httpx.MockTransport(self.answer)
        monkeypatch.setattr(
            rest_connector,
            "_client",
            lambda: httpx.Client(transport=transport, base_url="http://x"),
        )

    def answer(self, request):
        with self.lock:
            self.started.append(time.monotonic())
            if self.open >= self.limit:
                self.rejected += 1
                return httpx.Response(429, headers={"Retry-After": "0.01"})
            self.open += 1
            self.most_open = max(self.most_open, self.open)
        time.sleep(0.02)
        start = int(request.url.params.get("offset", 0))
        if page := request.url.params.get("page"):
            start = (int(page) - 1) * 10
        size = self.sizes[start % len(self.sizes)] if self.sizes else 10
        with self.lock:
            self.open -= 1
        return httpx.Response(200, json=[{"id": i} for i in range(start, min(start + size, 205))])


def read_ids(**arguments):
    result = rest_connector.rest_read({"path": "/", **arguments})
    assert result.ok, result.metadata
    return [row.id for row in result.spark_df.collect()], result.metadata


BY_PAGE = {"pagination": "page"}
BY_OFFSET = {"pagination": "offset", "page_param": "offset"}


@pytest.mark.parametrize("arguments", [BY_PAGE, BY_OFFSET], ids=["page", "offset"])
def test_rest_reads_pages_in_parallel(spark, monkeypatch, arguments):
    api = PagedApi(monkeypatch, PARALLEL_REQUESTS=8)
    ids, metadata = read_ids(**arguments)
    assert ids == list(range(205))  # In order, with nothing missing or repeated.
    assert 4 <= api.most_open <= 8
    assert metadata["truncated"] is False


def test_rest_slows_down_when_the_api_is_busy(spark, monkeypatch):
    api = PagedApi(monkeypatch, limit=1, PARALLEL_REQUESTS=32)
    assert read_ids(**BY_PAGE)[0] == list(range(205))
    assert 0 < api.rejected < 20


def test_rest_keeps_to_the_requests_per_second(spark, monkeypatch):
    api = PagedApi(monkeypatch, PARALLEL_REQUESTS=8, REQUESTS_PER_SECOND=50)
    read_ids(**BY_PAGE)
    started = sorted(api.started)
    assert (started[-1] - started[0]) / (len(started) - 1) > 0.019


def test_rest_handles_uneven_offset_pages(spark, monkeypatch):
    PagedApi(monkeypatch, sizes=(10, 7, 9), PARALLEL_REQUESTS=8)
    assert read_ids(**BY_OFFSET)[0] == list(range(205))


def test_rest_parallel_reads_respect_max_pages(spark, monkeypatch):
    api = PagedApi(monkeypatch, PARALLEL_REQUESTS=8)
    ids, metadata = read_ids(**BY_PAGE, max_pages=6)
    assert ids == list(range(60))
    assert (metadata["pages"], metadata["truncated"], len(api.started)) == (6, True, 6)


def test_rest_stops_at_the_first_error(monkeypatch):
    api = PagedApi(monkeypatch, PARALLEL_REQUESTS=4)
    answer = api.answer
    broken = lambda request: (  # noqa: E731
        httpx.Response(500) if request.url.params["page"] == "5" else answer(request)
    )
    client = lambda: httpx.Client(transport=httpx.MockTransport(broken), base_url="http://x")  # noqa: E731
    monkeypatch.setattr(rest_connector, "_client", client)
    result = rest_connector.rest_read({"path": "/", **BY_PAGE})
    assert result.metadata["error_type"] == "HTTPStatusError"
    assert len(api.started) < 12


def test_rest_token_stays_on_the_configured_server(api):
    foreign = rest_connector.rest_read({"path": "/users/foreign-link", "pagination": "link"})
    assert foreign.metadata["error_type"] == "PermissionError"
    for path in ("http://attacker.test/", "//attacker.test/", "/../admin"):
        assert rest_connector.rest_read({"path": path}).metadata["error_type"] == "ValidationError"


def test_rest_write_to_webhook(api, spark):
    api.state.received.clear()
    df = spark.sql("SELECT id, date '2024-01-02' AS day FROM range(5)")
    result = rest_connector.rest_write({"path": "/webhook", "batch_size": 2}, df=df)
    assert result.ok, result.metadata
    assert (result.row_count, result.metadata["requests"]) == (5, 3)
    assert len(api.state.received) == 5
    assert api.state.received[0]["day"] == "2024-01-02"


# --- GraphQL, dlt, Meltano ----------------------------------------------------------------


def test_graphql(api, spark):
    assert graphql_connector.health_check().metadata["query_type"] == "Query"
    result = graphql_connector.graphql_read({"query": GRAPHQL_USERS, "records_path": "users"})
    assert result.ok, result.metadata
    assert (result.row_count, result.metadata["pages"]) == (25, 3)


def test_graphql_errors(api):
    wrong = graphql_connector.graphql_read({"query": "{ nope }", "records_path": "nope"})
    assert "GraphQL errors" in wrong.metadata["error"]
    mutation = {"query": "mutation M { deleteAll }", "records_path": "x"}
    assert graphql_connector.graphql_read(mutation).metadata["error_type"] == "ValidationError"


def test_dlt(api, spark, spark_files):
    assert dlt_connector.health_check().ok
    arguments = {"resource": "api_users", "path": "/users/link"}
    result = dlt_connector.dlt_read(arguments)
    assert result.ok, result.metadata
    assert result.row_count == 25
    assert set(result.metadata["tables"]) == {"api_users", "api_users__tags"}
    assert dlt_connector.dlt_read(arguments).row_count == 25  # replace is the default
    assert dlt_connector.dlt_read({**arguments, "write_disposition": "append"}).row_count == 50


def test_meltano_reads_singer_messages(spark, monkeypatch, tmp_path):
    """Runs a script named "invoke" with Python, standing in for "meltano invoke <tap>"."""
    (tmp_path / "invoke").write_text(
        "print('starting')\n"
        'print(\'{"type": "SCHEMA", "stream": "issues", "schema": {}}\')\n'
        'print(\'{"type": "RECORD", "stream": "issues", "record": {"id": 1}}\')\n'
        'print(\'{"type": "RECORD", "stream": "users", "record": {"id": 9}}\')\n'
    )
    monkeypatch.setenv("MELTANO_PROJECT_DIR", str(tmp_path))
    monkeypatch.setenv("MELTANO_EXECUTABLE", sys.executable)
    result = meltano_connector.meltano_read({"tap": "tap-test", "stream": "issues"})
    assert result.ok, result.metadata
    assert result.row_count == 1
    missing = meltano_connector.meltano_read({"tap": "tap-test", "stream": "other"})
    assert "issues" in missing.metadata["error"]


# --- Arrow Flight -------------------------------------------------------------------------


def test_flight_round_trip(flight_server, spark):
    assert flight_connector.health_check().metadata["datasets"] == ["numbers"]
    result = flight_connector.flight_read({"path": "numbers"})
    assert result.ok, result.metadata
    assert (result.row_count, result.metadata["streams"]) == (1000, 2)
    written = flight_connector.flight_write({"path": "copy"}, df=result.spark_df.limit(10))
    assert written.ok, written.metadata
    assert flight_connector.flight_read({"path": "copy"}).row_count == 10
    assert not flight_connector.flight_read({"path": "missing"}).ok


# --- Files --------------------------------------------------------------------------------


@pytest.mark.parametrize("file_format", ["parquet", "orc", "json", "csv"])
def test_file_round_trip(spark, spark_files, file_format):
    arguments = {"path": f"people {file_format}", "format": file_format}
    df = spark.sql("SELECT id, concat('n', id) AS name, id % 2 AS part FROM range(20)")
    written = filesystem_connector.filesystem_write(
        {**arguments, "num_files": 2, "partition_by": ["part"]}, df=df
    )
    assert written.ok, written.metadata
    result = filesystem_connector.filesystem_read(arguments)
    assert result.ok, result.metadata
    assert result.row_count == 20
    assert 2 <= result.metadata["files"] <= 4
    assert result.spark_df.agg({"id": "sum"}).first()[0] == 190
    assert not filesystem_connector.filesystem_write(arguments, df=df).ok  # The folder has data.


def test_files_outside_the_data_folder_are_refused(spark):
    for path in ("../secret.csv", "C:/Windows/win.ini", "/etc/passwd"):
        result = filesystem_connector.filesystem_read({"path": path, "format": "text"})
        assert result.metadata["error_type"] in ("PermissionError", "AnalysisException")
    assert not filesystem_connector.filesystem_write({"path": "."}, df=spark.range(1)).ok


def test_missing_package_explains_what_to_do(spark):
    """CI loads each package only in the job that tests it, and this one never with Avro."""
    result = filesystem_connector.filesystem_read({"path": "x", "format": "avro"})
    assert "SPARK_CONNECTORS" in result.metadata["error"]


# --- Shared logic -------------------------------------------------------------------------


def test_rows_with_mixed_types_and_missing_keys(spark):
    day = datetime.date(2024, 1, 2)
    rows = [
        {"id": 1, "mixed": 5, "day": day, "empty": None, "nested": {"x": 1}},
        {"id": 2, "mixed": "five", "price": decimal.Decimal("1.50"), "key": uuid.UUID(int=1)},
    ]
    df = rows_to_df(spark, rows).orderBy("id")
    first, second = df.collect()
    assert (first.mixed, first.day, first.empty, first.price) == ("5", day, None, None)
    assert first.nested.x == 1
    assert (second.mixed, second.price) == ("five", decimal.Decimal("1.50"))
    assert "00000000-0000-0000-0000-000000000001" in second.key
    assert rows_to_df(spark, []).count() == 0


@pytest.mark.parametrize("count", [1, 3, 16])
def test_token_ranges_cover_the_ring_without_gaps(count):
    ranges = split_tokens(count)
    assert len(ranges) == count
    assert ranges[0][0] == -(2**63) and ranges[-1][1] == 2**63 - 1
    assert all(left[1] == right[0] for left, right in zip(ranges, ranges[1:], strict=False))


def test_unsafe_or_incomplete_arguments_are_refused():
    write_stage = {"collection": "c", "pipeline": [{"$out": "other"}]}
    window = {"topic": "t", "stream_name": "s", "row_schema": "id INT", "window": "1 minute"}
    for result in (
        mongodb_connector.mongodb_read(write_stage),
        kafka_connector.kafka_stream(window),
        kafka_connector.kafka_stream({**window, "stream_name": "../x"}),
    ):
        assert result.metadata["error_type"] == "ValidationError"
