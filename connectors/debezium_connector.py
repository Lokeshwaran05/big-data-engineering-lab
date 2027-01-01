"""Debezium connector: turn change events in Kafka into rows ready for a MERGE."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors import kafka_connector
from connectors.base import ConnectorResult, connector_tool, success
from connectors.spark import DataFrameOutput, get_spark, publish

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class DebeziumReadInput(DataFrameOutput):
    """Read the change events of one table."""

    topic: str = Field(
        pattern=r"^[A-Za-z0-9._-]+$",
        max_length=249,
        description="Topic of the table, e.g. shop.public.orders.",
    )
    row_schema: str = Field(description="Columns of the table as DDL, e.g. 'id INT, name STRING'.")
    key_columns: list[str] = Field(
        default_factory=list,
        description="Primary key. If set, only the newest change of each key is returned.",
    )
    starting_offsets: str = Field(
        "earliest", description='earliest, or JSON such as {"topic": {"0": 100}}.'
    )


@connector_tool("debezium_health_check")
def health_check() -> ConnectorResult:
    """Check that the Kafka cluster holding the change events is reachable.

    This does not check the Debezium service itself. Does not start Spark.
    """
    result = kafka_connector.health_check()
    if not result.ok:
        raise ConnectionError(result.metadata["error"])
    return result


@connector_tool("debezium_read", DebeziumReadInput)
def debezium_read(
    params: DebeziumReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read Debezium JSON change events from Kafka as table rows.

    `_op` is c (insert), u (update), d (delete) or r (initial snapshot). Deleted rows contain
    the values before the delete. Set `key_columns` to get one row per key, ready to MERGE:
    delete where `_op` is d, otherwise insert or update.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    raw = kafka_connector.read_topic(
        spark or get_spark(), params.topic, params.starting_offsets, "latest"
    )
    event = (
        f"op STRING, ts_ms BIGINT, before STRUCT<{params.row_schema}>, "
        f"after STRUCT<{params.row_schema}>"
    )
    # Debezium wraps the event in "payload" when the JSON converter includes schemas.
    parsed = F.from_json(F.col("value").cast("string"), f"{event}, payload STRUCT<{event}>")
    events = raw.where("value IS NOT NULL").select(  # Null values are compaction markers.
        parsed.alias("e"), F.col("partition").alias("_partition"), F.col("offset").alias("_offset")
    )
    unwrapped = {
        name: F.coalesce(F.col(f"e.payload.{name}"), F.col(f"e.{name}")).alias(f"_{name}")
        for name in ("op", "ts_ms", "before", "after")
    }
    df = (
        events.select(*unwrapped.values(), "_partition", "_offset")
        .where("_op IN ('c', 'u', 'd', 'r')")
        .withColumn("row", F.when(F.col("_op") == "d", F.col("_before")).otherwise(F.col("_after")))
        .select("row.*", "_op", "_ts_ms", "_partition", "_offset")
    )
    if params.key_columns:
        # A key always goes to the same partition, so offsets give the order of its changes.
        newest = Window.partitionBy(*params.key_columns).orderBy(F.desc("_offset"))
        df = df.withColumn("_rank", F.row_number().over(newest)).where("_rank = 1").drop("_rank")
    operations = {row["_op"]: row["count"] for row in df.groupBy("_op").count().collect()}
    return success(
        row_count=sum(operations.values()),
        spark_df=df,
        operations=operations,
        **publish(df, params),
    )
