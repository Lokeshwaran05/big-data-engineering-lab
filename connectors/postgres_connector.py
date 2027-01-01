"""PostgreSQL connector: PySpark JDBC reads and writes, with connection capacity checks."""

from __future__ import annotations

import time
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

import psycopg
from pydantic import Field, field_validator, model_validator

from connectors.base import ConnectorResult, ToolInput, connector_tool, success
from connectors.connections import PostgresConnection
from connectors.spark import DataFrameOutput, get_spark, publish

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_TABLE_PATTERN = r"^[A-Za-z_][\w$]*(\.[A-Za-z_][\w$]*)?$"

_CAPACITY_SQL = """
SELECT current_setting('max_connections')::int,
       current_setting('superuser_reserved_connections')::int
         + coalesce(current_setting('reserved_connections', true)::int, 0),
       (SELECT count(*) FROM pg_stat_activity
         WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()),
       current_setting('server_version')
"""


class PostgresReadInput(DataFrameOutput):
    """Read a table or a pushed-down query. Provide exactly one of ``table`` or ``query``."""

    table: str | None = Field(
        None, pattern=_TABLE_PATTERN, description="Table to read, optionally schema-qualified."
    )
    query: str | None = Field(
        None,
        description="One SELECT (or WITH ... SELECT) that PostgreSQL runs before Spark reads the "
        "rows. Put filters, joins and aggregations here to move less data.",
    )
    partition_column: str | None = Field(
        None,
        description="Numeric, date or timestamp column used to split the read. Requires "
        "lower_bound, upper_bound and num_partitions.",
    )
    lower_bound: int | str | None = Field(
        None,
        description="Lowest partition value: an integer or an ISO date/timestamp. Bounds only set "
        "the partition stride; rows outside them are still returned.",
    )
    upper_bound: int | str | None = Field(
        None, description="Highest partition value, same type as lower_bound."
    )
    num_partitions: int | None = Field(
        None, ge=1, le=1000, description="Number of partitions, each using one connection."
    )
    fetch_size: int = Field(10_000, ge=1, description="Rows fetched per network round trip.")
    count_rows: bool = Field(
        True, description="Count the rows. If false the read stays lazy and row_count is null."
    )
    cache: bool = Field(
        False,
        description="Cache the rows while counting, so the timing covers a full read and later "
        "steps do not query PostgreSQL again. Requires count_rows.",
    )

    @field_validator("query")
    @classmethod
    def _single_statement(cls, query: str | None) -> str | None:
        if query is None:
            return None
        query = query.strip().rstrip(";").strip()
        if not query:
            raise ValueError("query is empty")
        if ";" in query:
            raise ValueError("query must be one statement without ';' (use chr(59) in literals)")
        return query

    @model_validator(mode="after")
    def _check_options(self) -> PostgresReadInput:
        if (self.table is None) == (self.query is None):
            raise ValueError("provide exactly one of 'table' or 'query'")
        if self.cache and not self.count_rows:
            raise ValueError("cache requires count_rows")

        partitioning = (
            self.partition_column,
            self.lower_bound,
            self.upper_bound,
            self.num_partitions,
        )
        if all(value is None for value in partitioning):
            return self
        if any(value is None for value in partitioning):
            raise ValueError(
                "partition_column, lower_bound, upper_bound and num_partitions must be set together"
            )
        if type(self.lower_bound) is not type(self.upper_bound):
            raise ValueError("lower_bound and upper_bound must have the same type")
        lower, upper = self.lower_bound, self.upper_bound
        if isinstance(lower, str):
            lower, upper = datetime.fromisoformat(lower), datetime.fromisoformat(upper)
        if lower >= upper:
            raise ValueError("lower_bound must be less than upper_bound")
        return self


class PostgresWriteInput(ToolInput):
    """Write a Spark temp view or Parquet data to a table."""

    table: str = Field(
        pattern=_TABLE_PATTERN, description="Target table, optionally schema-qualified."
    )
    source_view: str | None = Field(
        None, description="Spark temp view to write, e.g. one made with register_view."
    )
    source_parquet: str | None = Field(None, description="Parquet path to write.")
    mode: Literal["append", "overwrite", "error"] = Field(
        "append",
        description="append adds rows, overwrite deletes all existing rows first, error fails if "
        "the table exists.",
    )
    num_partitions: int = Field(4, ge=1, le=1000, description="Maximum parallel connections.")
    batch_size: int = Field(10_000, ge=1, description="Rows per INSERT batch.")


def check_connection_capacity(required: int = 1) -> dict[str, Any]:
    """Check that PostgreSQL has room for ``required`` more connections.

    Spark's JDBC source does not pool connections: every running partition opens its
    own. A large ``num_partitions`` can therefore exhaust the server and lock out other
    clients. This is a snapshot, not a reservation.

    Raises:
        RuntimeError: If there are fewer free connections than required.
    """
    with psycopg.connect(**PostgresConnection.from_env().psycopg_kwargs()) as connection:
        maximum, reserved, in_use, version = connection.execute(_CAPACITY_SQL).fetchone()
    available = max(maximum - reserved - in_use, 0)
    if required > available:
        raise RuntimeError(
            f"PostgreSQL has {available} free connections ({in_use} of {maximum} in use, "
            f"{reserved} reserved) but {required} are needed. Lower num_partitions."
        )
    return {
        "server_version": version,
        "max_connections": maximum,
        "connections_in_use": in_use,
        "connections_available": available,
    }


def _concurrent_connections(spark: SparkSession, partitions: int) -> int:
    """Spark runs at most one partition per core, so that caps open connections."""
    if spark.conf.get("spark.dynamicAllocation.enabled", "false") == "true":
        return partitions
    return min(partitions, spark.sparkContext.defaultParallelism)


@connector_tool("postgres_health_check")
def health_check() -> ConnectorResult:
    """Check that PostgreSQL is reachable and has free connections.

    Call this before postgres_read or postgres_write. It does not start Spark.
    """
    return success(**check_connection_capacity())


@connector_tool("postgres_read", PostgresReadInput)
def postgres_read(
    params: PostgresReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a PostgreSQL table or query result into a Spark DataFrame.

    Use `query` to make PostgreSQL filter, join or aggregate before any data moves. For
    large results, set the four partitioning fields to read in parallel. Set
    `register_view` to use the rows in another tool, and `preview_rows` to see a sample.
    The session is read-only, so data cannot be modified.
    """
    spark = spark or get_spark()
    capacity = check_connection_capacity(_concurrent_connections(spark, params.num_partitions or 1))

    # Spark rejects its "query" option together with partitionColumn, so a derived table is
    # used for both cases. The newlines keep a trailing "--" comment from hiding the ")".
    source = params.table or f"(\n{params.query}\n) AS pushed_query"
    reader = (
        spark.read.format("jdbc")
        .options(**PostgresConnection.from_env().jdbc_options())
        .option("options", "-c default_transaction_read_only=on")
        .option("dbtable", source)
        .option("fetchsize", params.fetch_size)
    )
    if params.partition_column:
        reader = (
            reader.option("partitionColumn", params.partition_column)
            .option("lowerBound", params.lower_bound)
            .option("upperBound", params.upper_bound)
            .option("numPartitions", params.num_partitions)
        )
    df = reader.load()

    if params.cache:
        df = df.persist()
    return success(
        row_count=df.count() if params.count_rows else None,
        spark_df=df,
        partitions=params.num_partitions or 1,
        pushed_down=params.query is not None,
        cached=params.cache,
        connections_available=capacity["connections_available"],
        **publish(df, params),
    )


@connector_tool("postgres_write", PostgresWriteInput)
def postgres_write(
    params: PostgresWriteInput | dict[str, Any],
    *,
    df: DataFrame | None = None,
    spark: SparkSession | None = None,
) -> ConnectorResult:
    """Write rows from a Spark temp view or Parquet path to a PostgreSQL table.

    Provide exactly one source. The table is created if it does not exist. Mode
    `overwrite` permanently removes the existing rows but keeps the table definition, so the
    columns must match. Each partition commits separately,
    so a failed write can leave some rows behind: check the table before retrying an append.
    """
    sources = (df, params.source_view, params.source_parquet)
    if sum(source is not None for source in sources) != 1:
        raise ValueError("provide exactly one source: source_view or source_parquet")
    if df is None:
        spark = spark or get_spark()
        if params.source_view:
            df = spark.table(params.source_view)
        else:
            df = spark.read.parquet(params.source_parquet)
    check_connection_capacity(_concurrent_connections(df.sparkSession, params.num_partitions))

    # Cache so that counting and writing see the same rows and the source is computed once.
    # storageLevel also detects a cached view; is_cached only knows about this Python object.
    already_cached = df.storageLevel.useMemory or df.storageLevel.useDisk
    if not already_cached:
        df.persist()
    try:
        row_count = df.count()
        start = time.perf_counter()
        (
            df.write.format("jdbc")
            .options(**PostgresConnection.from_env().jdbc_options())
            .option("dbtable", params.table)
            .option("numPartitions", params.num_partitions)
            .option("batchsize", params.batch_size)
            .option("truncate", "true")  # Overwrite keeps the table's types, indexes and grants.
            .mode(params.mode)
            .save()
        )
        write_time = round(time.perf_counter() - start, 6)
    finally:
        if not already_cached:
            df.unpersist()
    return success(
        row_count=row_count, table=params.table, mode=params.mode, write_time_sec=write_time
    )
