"""Kafka and Redpanda connector: batch reads, writes and Structured Streaming."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pydantic import Field, model_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import FilesConnection, KafkaConnection
from connectors.spark import (
    DataFrameOutput,
    DocumentOutput,
    ViewSource,
    get_spark,
    publish,
    require_package,
    reshape,
    resolve_source,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_TOPIC = Field(pattern=r"^[A-Za-z0-9._-]+$", max_length=249, description="Topic name.")
_ROW_SCHEMA = Field(
    None,
    description="Columns of a JSON value as DDL, e.g. 'id INT, name STRING'. Without it the value "
    "is returned as text.",
)


class KafkaReadInput(DocumentOutput):
    """Read a range of a topic once."""

    topic: str = _TOPIC
    row_schema: str | None = _ROW_SCHEMA
    starting_offsets: str = Field(
        "earliest", description='earliest, or JSON such as {"topic": {"0": 100}}.'
    )
    ending_offsets: str = Field("latest", description="latest, or JSON in the same form.")


class KafkaWriteInput(ViewSource):
    """Send a view to a topic."""

    topic: str = _TOPIC
    key_column: str | None = Field(
        None, description="Column used as key. Messages with the same key keep their order."
    )


class KafkaStreamInput(DataFrameOutput):
    """Process new messages with Structured Streaming."""

    topic: str = _TOPIC
    stream_name: str = Field(
        pattern=r"^[\w-]+$",
        description="Names the saved position. Repeating a call with the same name continues "
        "where it stopped.",
    )
    row_schema: str = Field(description="Columns of the JSON value as DDL.")
    event_time_column: str | None = Field(
        None, description="TIMESTAMP column of the value. Required for window."
    )
    window: str | None = Field(
        None, description="Count messages per time window of this length, e.g. '1 minute'."
    )
    watermark: str = Field(
        "10 minutes",
        description="How late a message may arrive and still be counted in its window.",
    )
    timeout_seconds: int = Field(300, ge=1, le=3600, description="Stop with an error after this.")

    @model_validator(mode="after")
    def _window_needs_time(self) -> KafkaStreamInput:
        if self.window and not self.event_time_column:
            raise ValueError("window requires event_time_column")
        return self


def decode(df: DataFrame, row_schema: str | None) -> DataFrame:
    """Turn raw Kafka records into columns, with the record position in ``_`` columns."""
    from pyspark.sql import functions as F

    value = F.col("value").cast("string")
    columns = [
        F.col("key").cast("string").alias("_key"),
        F.col("partition").alias("_partition"),
        F.col("offset").alias("_offset"),
        F.col("timestamp").alias("_timestamp"),
    ]
    if row_schema is None:
        return df.select(value.alias("value"), *columns)
    return df.select(F.from_json(value, row_schema).alias("v"), *columns).select(
        "v.*", "_key", "_partition", "_offset", "_timestamp"
    )


def read_topic(spark: SparkSession, topic: str, starting: str, ending: str) -> DataFrame:
    """Batch-read raw records. Shared with the Debezium connector."""
    require_package(spark, "kafka")
    return (
        spark.read.format("kafka")
        .options(**KafkaConnection.from_env().spark_options())
        .option("subscribe", topic)
        .option("startingOffsets", starting)
        .option("endingOffsets", ending)
        .load()
    )


@connector_tool("kafka_health_check")
def health_check() -> ConnectorResult:
    """Check that Kafka or Redpanda is reachable and list its topics. Does not start Spark."""
    from confluent_kafka.admin import AdminClient

    client = AdminClient(KafkaConnection.from_env().client_config())
    metadata = client.list_topics(timeout=10)
    return success(
        brokers=len(metadata.brokers),
        topics=sorted(name for name in metadata.topics if not name.startswith("_")),
    )


@connector_tool("kafka_read", KafkaReadInput)
def kafka_read(
    params: KafkaReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read messages from a Kafka or Redpanda topic into a Spark DataFrame, once.

    Set `row_schema` to turn JSON values into columns. Each message's key and position are in
    the `_key`, `_partition`, `_offset` and `_timestamp` columns. Messages that do not match
    the schema have null columns.
    """
    raw = read_topic(
        spark or get_spark(), params.topic, params.starting_offsets, params.ending_offsets
    )
    df = reshape(decode(raw, params.row_schema), params)
    return success(row_count=df.count(), spark_df=df, **publish(df, params))


@connector_tool("kafka_write", KafkaWriteInput)
def kafka_write(
    params: KafkaWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Send each row of a Spark temp view to a Kafka or Redpanda topic as a JSON message.

    Delivery is at least once: repeating a failed write can duplicate messages.
    """
    from pyspark.sql import functions as F

    df = resolve_source(params.source_view, df)
    require_package(df.sparkSession, "kafka")
    messages = df.select(
        (F.col(params.key_column) if params.key_column else F.lit(None))
        .cast("string")
        .alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )
    row_count = df.count()
    (
        messages.write.format("kafka")
        .options(**KafkaConnection.from_env().spark_options())
        .option("topic", params.topic)
        .save()
    )
    return success(row_count=row_count, topic=params.topic)


@connector_tool("kafka_stream", KafkaStreamInput)
def kafka_stream(
    params: KafkaStreamInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Process the messages that arrived since the last call, then stop.

    Uses Structured Streaming with a checkpoint, so each message is added to the output
    exactly once. The result contains the output of every call with this `stream_name`, while
    `row_count` is only the messages processed now. With `window`, a window appears once the
    watermark has passed its end. Use a new `stream_name` if you change other settings.
    """
    from pyspark.sql import functions as F

    spark = spark or get_spark()
    require_package(spark, "kafka")
    root = FilesConnection.from_env().resolve(f"streams/{params.stream_name}")
    output = root / "data"
    output.mkdir(parents=True, exist_ok=True)

    source = (
        spark.readStream.format("kafka")
        .options(**KafkaConnection.from_env().spark_options())
        .option("subscribe", params.topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    stream = decode(source, params.row_schema)
    if params.window:
        time_column = params.event_time_column
        stream = (
            stream.withWatermark(time_column, params.watermark)
            .groupBy(F.window(time_column, params.window))
            .count()
            .select("window.start", "window.end", "count")
        )
    query = (
        stream.writeStream.format("parquet")
        .option("path", output.as_posix())
        .option("checkpointLocation", (root / "checkpoint").as_posix())
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    try:
        if not query.awaitTermination(params.timeout_seconds):
            raise TimeoutError(f"Stream did not finish in {params.timeout_seconds} seconds")
    finally:
        query.stop()
    progress = query.recentProgress
    df = spark.read.schema(stream.schema).parquet(output.as_posix())
    return success(
        row_count=sum(batch["numInputRows"] for batch in progress),
        spark_df=df,
        batches=len(progress),
        **publish(df, params),
    )
