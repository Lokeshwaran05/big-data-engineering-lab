"""PostgreSQL connector: PySpark JDBC reads and writes, with connection capacity checks."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import psycopg

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import PostgresConnection
from connectors.jdbc import JdbcReadInput, JdbcWriteInput, jdbc_read, jdbc_source, jdbc_write
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_CAPACITY_SQL = """
SELECT current_setting('max_connections')::int,
       current_setting('superuser_reserved_connections')::int
         + coalesce(current_setting('reserved_connections', true)::int, 0),
       (SELECT count(*) FROM pg_stat_activity
         WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()),
       current_setting('server_version')
"""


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


@connector_tool("postgres_read", JdbcReadInput)
def postgres_read(
    params: JdbcReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a PostgreSQL table or query result into a Spark DataFrame.

    Use `query` to make PostgreSQL filter, join or aggregate before any data moves. For
    large results, set the four partitioning fields to read in parallel. Set
    `register_view` to use the rows in another tool, and `preview_rows` to see a sample.
    The session is read-only, so data cannot be modified.
    """
    spark = spark or get_spark()
    capacity = check_connection_capacity(_concurrent_connections(spark, params.num_partitions or 1))
    options = PostgresConnection.from_env().jdbc_options()
    options["options"] = "-c default_transaction_read_only=on"
    return jdbc_read(
        "postgres",
        params,
        options,
        spark,
        connections_available=capacity["connections_available"],
    )


@connector_tool("postgres_write", JdbcWriteInput)
def postgres_write(
    params: JdbcWriteInput | dict[str, Any],
    *,
    df: DataFrame | None = None,
    spark: SparkSession | None = None,
) -> ConnectorResult:
    """Write rows from a Spark temp view or Parquet path to a PostgreSQL table.

    Provide exactly one source. The table is created if it does not exist. Mode
    `overwrite` permanently removes the existing rows but keeps the table definition, so the
    columns must match. Each partition commits separately, so a failed write can leave some
    rows behind: check the table before retrying an append.
    """
    spark = spark or get_spark()
    df = jdbc_source(params, df, spark)
    check_connection_capacity(_concurrent_connections(spark, params.num_partitions))
    options = PostgresConnection.from_env().jdbc_options()
    return jdbc_write("postgres", params, options, df, params.mode)
