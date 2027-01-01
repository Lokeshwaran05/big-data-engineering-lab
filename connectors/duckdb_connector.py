"""DuckDB connector: run SQL on a local .duckdb file and hand the result to Spark."""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal

import duckdb
from pydantic import Field

from connectors.base import ConnectorResult, ToolInput, connector_tool, success
from connectors.connections import DuckDBConnection
from connectors.spark import DataFrameOutput, get_spark, publish

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# Within a process DuckDB shares one instance per file, and that instance cannot be opened
# read-only and read-write at once. Running one call at a time avoids conflicts when an agent
# makes parallel tool calls, and keeps benchmark timings from affecting each other.
_LOCK = threading.Lock()

# Types Spark cannot read, or that DuckDB writes to Parquet with a loss of precision.
_SPARK_CASTS = {
    "UTINYINT": "SMALLINT",
    "USMALLINT": "INTEGER",
    "UINTEGER": "BIGINT",
    "UBIGINT": "DECIMAL(20,0)",
    "HUGEINT": "DECIMAL(38,0)",
    "UHUGEINT": "DECIMAL(38,0)",
    "TIMESTAMP_S": "TIMESTAMP",
    "TIMESTAMP_MS": "TIMESTAMP",
    "TIMESTAMP_NS": "TIMESTAMP",
    "TIME": "VARCHAR",
    "TIME WITH TIME ZONE": "VARCHAR",
    "INTERVAL": "VARCHAR",
    "UUID": "VARCHAR",
    "JSON": "VARCHAR",
    "BIT": "VARCHAR",
}


class DuckDBQueryInput(DataFrameOutput):
    """Run one SELECT and load the result into Spark."""

    sql: str = Field(min_length=1, description="One SELECT statement in DuckDB SQL.")
    transfer: Literal["arrow", "parquet"] = Field(
        "arrow",
        description="arrow passes the result through memory and suits small and medium results. "
        "parquet writes a staging file that Spark scans, for large results or to benchmark Spark "
        "on the same data.",
    )


class DuckDBExecuteInput(ToolInput):
    """Run SQL that changes the database."""

    sql: str = Field(
        min_length=1, description="One or more DuckDB statements, e.g. CREATE TABLE or INSERT."
    )


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


@contextmanager
def _connect(*, read_only: bool) -> Iterator[duckdb.DuckDBPyConnection]:
    settings = DuckDBConnection.from_env()
    if read_only and not settings.path.is_file():
        raise FileNotFoundError(f"DuckDB file not found: {settings.path}")
    settings.path.parent.mkdir(parents=True, exist_ok=True)
    with _LOCK, duckdb.connect(str(settings.path), read_only=read_only) as connection:
        if not settings.allow_external_access:
            # Stop agent-written SQL from reading or writing other files and URLs.
            staging = _quote_literal(settings.staging_dir.resolve().as_posix())
            connection.execute(f"SET allowed_directories = [{staging}]")
            connection.execute("SET enable_external_access = false")
        yield connection


def _spark_compatible(connection: duckdb.DuckDBPyConnection, sql: str) -> tuple[str, list[str]]:
    """Wrap a query so its top-level columns have types Spark can read exactly."""
    subquery = f"(\n{sql}\n)"
    casts = []
    for name, dtype, *_ in connection.execute(f"DESCRIBE SELECT * FROM {subquery}").fetchall():
        target = "VARCHAR" if dtype.startswith("ENUM(") else _SPARK_CASTS.get(dtype)
        if target:
            column = _quote_identifier(name)
            casts.append(f"CAST({column} AS {target}) AS {column}")
    replace = f" REPLACE ({', '.join(casts)})" if casts else ""
    return f"SELECT *{replace} FROM {subquery}", casts


@connector_tool("duckdb_health_check")
def health_check() -> ConnectorResult:
    """Check that the DuckDB file exists and can be queried.

    Call this before duckdb_query. Returns the tables in the database. Does not start Spark.
    """
    with _connect(read_only=True) as connection:
        version = connection.execute("SELECT version()").fetchone()[0]
        tables = connection.execute(
            "SELECT table_schema || '.' || table_name FROM information_schema.tables ORDER BY 1"
        ).fetchall()
    return success(duckdb_version=version, tables=[name for (name,) in tables])


@connector_tool("duckdb_query", DuckDBQueryInput)
def duckdb_query(
    params: DuckDBQueryInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Run a SELECT in DuckDB and return the result as a Spark DataFrame.

    The database is opened read-only. `metadata.duckdb_time_sec` is the time DuckDB took,
    without the hand-off to Spark, so use it to compare engines. With `transfer` set to
    "parquet", `metadata.parquet_path` is the staging file, which is not deleted
    automatically. Set `register_view` to use the rows in another tool, and `preview_rows`
    to see a sample.
    """
    statements = duckdb.extract_statements(params.sql)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError("duckdb_query accepts one SELECT; use duckdb_execute for other SQL")
    sql = statements[0].query.strip().rstrip(";")

    metadata: dict[str, Any] = {"transfer": params.transfer}
    with _connect(read_only=True) as connection:
        compatible_sql, metadata["casts"] = _spark_compatible(connection, sql)
        start = time.perf_counter()
        if params.transfer == "arrow":
            table = connection.sql(compatible_sql).to_arrow_table()
            row_count = table.num_rows
        else:
            staging_dir = DuckDBConnection.from_env().staging_dir.resolve()
            staging_dir.mkdir(parents=True, exist_ok=True)
            path = (staging_dir / f"{uuid.uuid4().hex}.parquet").as_posix()
            row_count = connection.execute(
                f"COPY ({compatible_sql}) TO {_quote_literal(path)} (FORMAT parquet)"
            ).fetchone()[0]
            metadata["parquet_path"] = path
        metadata["duckdb_time_sec"] = round(time.perf_counter() - start, 6)

    spark = spark or get_spark()
    if params.transfer == "arrow":
        df = spark.createDataFrame(table)
    else:
        df = spark.read.parquet(path)
    return success(row_count=row_count, spark_df=df, **metadata, **publish(df, params))


@connector_tool("duckdb_execute", DuckDBExecuteInput)
def duckdb_execute(params: DuckDBExecuteInput | dict[str, Any]) -> ConnectorResult:
    """Run DuckDB statements that create tables or change data.

    Creates the database file if it does not exist. All statements run in one transaction,
    so a failure changes nothing. `row_count` is the number of rows changed by the last
    statement. Use duckdb_query to read data.
    """
    with _connect(read_only=False) as connection:
        connection.begin()
        connection.execute(params.sql)
        columns = [column[0] for column in connection.description or []]
        row_count = connection.fetchone()[0] if columns == ["Count"] else 0
        connection.commit()
    return success(row_count=row_count)
