"""Apache Cassandra and ScyllaDB connector, using the Python driver.

The Spark Cassandra connector has no Spark 4 release. This connector applies the same idea,
splitting a scan by token range, but rows pass through the Spark driver process. It therefore
suits tables that fit in its memory.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import CassandraConnection
from connectors.spark import (
    DataFrameOutput,
    ViewSource,
    iter_batches,
    resolve_source,
    rows_result,
)

if TYPE_CHECKING:
    from cassandra.cluster import Session
    from pyspark.sql import DataFrame, SparkSession

_NAME = r"^[A-Za-z]\w*$"
_MIN_TOKEN, _MAX_TOKEN = -(2**63), 2**63 - 1


class CassandraReadInput(DataFrameOutput):
    """Scan a table."""

    table: str = Field(pattern=_NAME, description="Table in the configured keyspace.")
    columns: list[str] = Field(
        default_factory=list, description="Columns to read. Empty reads all of them."
    )
    token_ranges: int = Field(
        16, ge=1, le=1024, description="Number of token ranges the scan is split into."
    )
    concurrency: int = Field(8, ge=1, le=100, description="Token ranges read at the same time.")


class CassandraWriteInput(ViewSource):
    """Write a view to a table."""

    table: str = Field(pattern=_NAME, description="Existing table in the configured keyspace.")
    concurrency: int = Field(50, ge=1, le=500, description="Inserts in flight at the same time.")


@contextmanager
def _session(use_keyspace: bool = True) -> Iterator[Session]:
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    from cassandra.query import dict_factory

    settings = CassandraConnection.from_env()
    auth = PlainTextAuthProvider(settings.user, settings.secret()) if settings.user else None
    hosts = [host.strip() for host in settings.host.split(",")]
    with Cluster(hosts, port=settings.port, auth_provider=auth, connect_timeout=10) as cluster:
        session = cluster.connect(settings.keyspace if use_keyspace else None)
        session.row_factory = dict_factory
        yield session


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def split_tokens(count: int) -> list[tuple[int, int]]:
    """Split the Murmur3 token ring into ranges that exclude their start and include their end."""
    width = 2**64
    bounds = [_MIN_TOKEN + width * i // count for i in range(count)] + [_MAX_TOKEN]
    return list(zip(bounds[:-1], bounds[1:], strict=True))


def _plain(value: Any) -> Any:
    """Convert the driver's own types to standard Python ones."""
    from cassandra.util import Date, Duration, OrderedMap, SortedSet, Time

    if isinstance(value, Date):
        try:
            return value.date()
        except (ValueError, OverflowError):
            return str(value)  # Outside the years that Python and Spark support.
    if isinstance(value, (Time, Duration, uuid.UUID)):
        return str(value)
    if isinstance(value, (list, set, SortedSet)):
        return [_plain(item) for item in value]
    if isinstance(value, (dict, OrderedMap)):
        return {str(_plain(key)): _plain(item) for key, item in value.items()}
    return value


@connector_tool("cassandra_health_check")
def health_check() -> ConnectorResult:
    """Check that Cassandra or ScyllaDB is reachable. Does not start Spark."""
    with _session(use_keyspace=False) as session:
        row = session.execute("SELECT cluster_name, release_version FROM system.local").one()
        return success(**row)


@connector_tool("cassandra_read", CassandraReadInput)
def cassandra_read(
    params: CassandraReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Scan a Cassandra or ScyllaDB table into Spark, reading token ranges in parallel.

    This reads the whole table, and the rows must fit in the driver's memory.
    """
    from cassandra.concurrent import execute_concurrent_with_args

    with _session() as session:
        tables = session.cluster.metadata.keyspaces[session.keyspace].tables
        if params.table not in tables:
            raise ValueError(f"No table {params.table!r}. Tables: {sorted(tables)}")
        key = ", ".join(_quote(column.name) for column in tables[params.table].partition_key)
        columns = ", ".join(map(_quote, params.columns)) or "*"
        statement = session.prepare(
            f"SELECT {columns} FROM {_quote(params.table)} "
            f"WHERE token({key}) > ? AND token({key}) <= ?"
        )
        results = execute_concurrent_with_args(
            session, statement, split_tokens(params.token_ranges), concurrency=params.concurrency
        )
        rows = [
            {name: _plain(value) for name, value in row.items()}
            for result in results
            for row in result.result_or_exc
        ]
    return rows_result(rows, params, spark, token_ranges=params.token_ranges)


@connector_tool("cassandra_write", CassandraWriteInput)
def cassandra_write(
    params: CassandraWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Write the rows of a Spark temp view to an existing Cassandra or ScyllaDB table.

    Rows with an existing primary key are replaced, so a failed write is safe to repeat.
    """
    from cassandra.concurrent import execute_concurrent_with_args

    df = resolve_source(params.source_view, df)
    columns = ", ".join(map(_quote, df.columns))
    markers = ", ".join("?" * len(df.columns))
    count = 0
    with _session() as session:
        statement = session.prepare(
            f"INSERT INTO {_quote(params.table)} ({columns}) VALUES ({markers})"
        )
        for rows in iter_batches(df, 5000):
            values = [tuple(row.values()) for row in rows]
            execute_concurrent_with_args(session, statement, values, concurrency=params.concurrency)
            count += len(rows)
    return success(row_count=count, table=params.table)
