"""ClickHouse connector, using JDBC.

The native clickhouse-spark-runtime has no build for Spark 4.3 yet (4.2 is the newest).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import httpx
from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import ClickHouseConnection
from connectors.jdbc import JdbcReadInput, JdbcWriteInput, jdbc_read, jdbc_source, jdbc_write
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class ClickHouseWriteInput(JdbcWriteInput):
    """Write a Spark temp view or Parquet data to a ClickHouse table."""

    order_by: list[str] = Field(
        default_factory=list,
        description="Sorting key used if the table is created. Choose the columns most queries "
        "filter on. They must not contain nulls.",
    )
    batch_size: int = Field(
        100_000, ge=1, description="Rows per INSERT. ClickHouse is fastest with large batches."
    )


_TYPES = {
    "tinyint": "Int8",
    "smallint": "Int16",
    "int": "Int32",
    "bigint": "Int64",
    "float": "Float32",
    "double": "Float64",
    "string": "String",
    "binary": "String",
    "boolean": "Bool",
    "date": "Date32",
    "timestamp": "DateTime64(6)",
    "timestamp_ntz": "DateTime64(6)",
}


def _execute(statement: str) -> str:
    settings = ClickHouseConnection.from_env()
    response = httpx.post(
        settings.http_url,
        params={"database": settings.database},
        headers={"X-ClickHouse-User": settings.user, "X-ClickHouse-Key": settings.secret()},
        content=statement,
        timeout=30,
    )
    if response.is_error:
        raise RuntimeError(f"ClickHouse refused the request: {response.text.strip()[:500]}")
    return response.text.strip()


def _table_definition(df: DataFrame, order_by: list[str]) -> str:
    """Define columns here, because Spark's own CREATE TABLE makes them non-nullable.

    ClickHouse then silently stores nulls as empty strings and zeros.
    """
    columns = []
    for name, spark_type in df.dtypes:
        dtype = _TYPES.get(spark_type)
        if spark_type.startswith("decimal("):
            dtype = spark_type.capitalize()
        if dtype is None:
            raise ValueError(f"Column {name!r} has type {spark_type}; convert it to a string")
        if name not in order_by:
            dtype = f"Nullable({dtype})"
        columns.append(f"{_quote(name)} {dtype}")
    key = ", ".join(map(_quote, order_by))
    return f"({', '.join(columns)}) ENGINE = MergeTree ORDER BY ({key})"


def _quote(name: str) -> str:
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


@connector_tool("clickhouse_health_check")
def health_check() -> ConnectorResult:
    """Check that ClickHouse is reachable and accepts the credentials. Does not start Spark."""
    return success(server_version=_execute("SELECT version()"))


@connector_tool("clickhouse_read", JdbcReadInput)
def clickhouse_read(
    params: JdbcReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a ClickHouse table or query result into a Spark DataFrame.

    Put aggregations in `query`: ClickHouse runs them far faster than moving the raw rows.
    Convert Array, Map and Tuple columns to strings in `query`, because JDBC cannot carry them.
    """
    options = ClickHouseConnection.from_env().jdbc_options()
    return jdbc_read("clickhouse", params, options, spark or get_spark())


@connector_tool("clickhouse_write", ClickHouseWriteInput)
def clickhouse_write(
    params: ClickHouseWriteInput | dict[str, Any],
    *,
    df: DataFrame | None = None,
    spark: SparkSession | None = None,
) -> ConnectorResult:
    """Write rows from a Spark temp view or Parquet path to a ClickHouse table.

    A missing table is created as a MergeTree sorted by `order_by`, with nullable columns. In
    a table you created yourself, ClickHouse stores nulls as empty strings or zeros in columns
    that are not Nullable. Mode `overwrite` drops and recreates the table.
    """
    df = jdbc_source(params, df, spark or get_spark())
    missing = sorted(set(params.order_by) - set(df.columns))
    if missing:
        raise ValueError(f"order_by columns are not in the source: {missing}")
    for column in params.order_by:
        if not df.where(df[column].isNull()).isEmpty():
            raise ValueError(f"order_by column {column!r} contains nulls")

    definition = _table_definition(df, params.order_by)
    if params.mode == "overwrite":
        _execute(f"DROP TABLE IF EXISTS {params.table}")
    guard = "IF NOT EXISTS " if params.mode == "append" else ""
    _execute(f"CREATE TABLE {guard}{params.table} {definition}")
    options = ClickHouseConnection.from_env().jdbc_options()
    result = jdbc_write("clickhouse", params, options, df)
    result.metadata["mode"] = params.mode
    return result
