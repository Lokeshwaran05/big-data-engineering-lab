"""Apache Pulsar connector, using the StreamNative Spark connector."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import httpx
from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import PulsarConnection
from connectors.spark import (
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

_TOPIC = Field(
    min_length=1, description="Topic name, e.g. events or persistent://tenant/namespace/events."
)


class PulsarReadInput(DocumentOutput):
    """Read everything currently in a topic."""

    topic: str = _TOPIC
    row_schema: str | None = Field(
        None,
        description="Columns of a JSON value as DDL, e.g. 'id INT, name STRING'. Without it the "
        "value is returned as text.",
    )


class PulsarWriteInput(ViewSource):
    """Send a view to a topic."""

    topic: str = _TOPIC


def _options(topic: str) -> dict[str, str]:
    settings = PulsarConnection.from_env()
    options = {"service.url": settings.service_url, "topic": topic}
    if settings.secret("token"):
        options["pulsar.client.authPluginClassName"] = (
            "org.apache.pulsar.client.impl.auth.AuthenticationToken"
        )
        options["pulsar.client.authParams"] = f"token:{settings.secret('token')}"
    return options


@connector_tool("pulsar_health_check")
def health_check() -> ConnectorResult:
    """Check that the Pulsar admin API is reachable. Does not start Spark."""
    settings = PulsarConnection.from_env()
    token = settings.secret("token")
    response = httpx.get(
        f"{settings.admin_url}/admin/v2/clusters",
        headers={"Authorization": f"Bearer {token}"} if token else {},
        timeout=10,
    )
    response.raise_for_status()
    return success(clusters=response.json())


@connector_tool("pulsar_read", PulsarReadInput)
def pulsar_read(
    params: PulsarReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read all messages in a Pulsar topic into a Spark DataFrame, once.

    Includes messages in tiered storage. Set `row_schema` to turn JSON values into columns.
    """
    from pyspark.sql import functions as F

    spark = spark or get_spark()
    require_package(spark, "pulsar")
    raw = (
        spark.read.format("pulsar")
        .options(**_options(params.topic))
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    value = F.col("value").cast("string")
    time = F.col("__publishTime").alias("_publish_time")
    if params.row_schema:
        df = raw.select(F.from_json(value, params.row_schema).alias("v"), time)
        df = df.select("v.*", "_publish_time")
    else:
        df = raw.select(value.alias("value"), time)
    df = reshape(df, params)
    return success(row_count=df.count(), spark_df=df, **publish(df, params))


@connector_tool("pulsar_write", PulsarWriteInput)
def pulsar_write(
    params: PulsarWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Send each row of a Spark temp view to a Pulsar topic as a JSON message."""
    from pyspark.sql import functions as F

    df = resolve_source(params.source_view, df)
    require_package(df.sparkSession, "pulsar")
    row_count = df.count()
    messages = df.select(F.to_json(F.struct("*")).alias("value"))
    messages.write.format("pulsar").options(**_options(params.topic)).save()
    return success(row_count=row_count, topic=params.topic)
