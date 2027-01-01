"""Inputs and logic shared by every connector that uses Spark's JDBC source."""

from __future__ import annotations

import time
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field, field_validator, model_validator

from connectors.base import ConnectorResult, success
from connectors.spark import DataFrameOutput, ViewSource, publish, require_package

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_TABLE_PATTERN = r"^[A-Za-z_][\w$]*(\.[A-Za-z_][\w$]*){0,2}$"


class JdbcReadInput(DataFrameOutput):
    """Read a table or a pushed-down query. Provide exactly one of ``table`` or ``query``."""

    table: str | None = Field(
        None, pattern=_TABLE_PATTERN, description="Table to read, optionally schema-qualified."
    )
    query: str | None = Field(
        None,
        description="One SELECT (or WITH ... SELECT) that the database runs before Spark reads "
        "the rows. Put filters, joins and aggregations here to move less data.",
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
        "steps do not query the database again. Requires count_rows.",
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
            raise ValueError("query must be one statement and cannot contain ';'")
        return query

    @model_validator(mode="after")
    def _check_options(self) -> JdbcReadInput:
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


class JdbcAppendInput(ViewSource):
    """Add the rows of a Spark temp view or Parquet data to a table."""

    table: str = Field(
        pattern=_TABLE_PATTERN, description="Target table, optionally schema-qualified."
    )
    source_parquet: str | None = Field(None, description="Parquet path to write.")
    num_partitions: int = Field(4, ge=1, le=1000, description="Maximum parallel connections.")
    batch_size: int = Field(10_000, ge=1, description="Rows per INSERT batch.")


class JdbcWriteInput(JdbcAppendInput):
    """Write a Spark temp view or Parquet data to a table."""

    mode: Literal["append", "overwrite", "error"] = Field(
        "append",
        description="append adds rows, overwrite deletes all existing rows first, error fails if "
        "the table exists.",
    )


def jdbc_read(
    connector: str,
    params: JdbcReadInput,
    options: dict[str, str],
    spark: SparkSession,
    **metadata: Any,
) -> ConnectorResult:
    """Read with Spark's JDBC source and return the standard result."""
    require_package(spark, connector)
    # Spark rejects its "query" option together with partitionColumn, so a derived table is
    # used for both cases. The newlines keep a trailing "--" comment from hiding the ")".
    source = params.table or f"(\n{params.query}\n) AS pushed_query"
    reader = (
        spark.read.format("jdbc")
        .options(**options)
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
        **metadata,
        **publish(df, params),
    )


def jdbc_source(params: JdbcAppendInput, df: DataFrame | None, spark: SparkSession) -> DataFrame:
    """Return the single DataFrame a write was given."""
    sources = (df, params.source_view, params.source_parquet)
    if sum(source is not None for source in sources) != 1:
        raise ValueError("provide exactly one source: source_view or source_parquet")
    if df is not None:
        return df
    if params.source_view:
        return spark.table(params.source_view)
    return spark.read.parquet(params.source_parquet)


def jdbc_write(
    connector: str,
    params: JdbcAppendInput,
    options: dict[str, str],
    df: DataFrame,
    mode: str = "append",
) -> ConnectorResult:
    """Write with Spark's JDBC sink and return the standard result."""
    require_package(df.sparkSession, connector)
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
            .options(**options)
            .option("dbtable", params.table)
            .option("numPartitions", params.num_partitions)
            .option("batchsize", params.batch_size)
            .option("truncate", "true")  # Keeps types, indexes and grants where supported.
            .mode(mode)
            .save()
        )
        write_time = round(time.perf_counter() - start, 6)
    finally:
        if not already_cached:
            df.unpersist()
    return success(row_count=row_count, table=params.table, mode=mode, write_time_sec=write_time)
