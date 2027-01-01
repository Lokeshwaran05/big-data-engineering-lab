"""Spark session creation and the DataFrame options shared by the read tools."""

from __future__ import annotations

import json
import os
import sys
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ToolInput

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

POSTGRES_JDBC_PACKAGE = "org.postgresql:postgresql:42.7.15"


class DataFrameOutput(ToolInput):
    """Options that let an agent see a result and pass it to another tool."""

    register_view: str | None = Field(
        None,
        pattern=r"^[A-Za-z_]\w*$",
        description="Register the result as this Spark temp view so later tools can use it.",
    )
    preview_rows: int = Field(
        0, ge=0, le=100, description="Number of sample rows to return in metadata.preview."
    )


def get_spark() -> SparkSession:
    """Return the active Spark session, or build one that includes the PostgreSQL driver.

    If you create the session yourself, add ``POSTGRES_JDBC_PACKAGE`` to
    ``spark.jars.packages``; packages cannot be added to a running session.
    """
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    # Without this, Windows workers can resolve to the Microsoft Store "python3" stub.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    master = os.environ.get("SPARK_MASTER") or "local[*]"
    builder = (
        SparkSession.builder.appName("lakehouse-agent-bench")
        .master(master)
        .config("spark.jars.packages", POSTGRES_JDBC_PACKAGE)
    )
    if master.startswith("local"):
        # Spark rejects machine names containing "_", and local mode needs no network access.
        builder = builder.config("spark.driver.host", "localhost").config(
            "spark.driver.bindAddress", "127.0.0.1"
        )
    return builder.getOrCreate()


def publish(df: DataFrame, output: DataFrameOutput) -> dict[str, Any]:
    """Apply the output options and return the metadata describing the DataFrame."""
    from pyspark.sql import functions as F

    metadata: dict[str, Any] = {"columns": dict(df.dtypes)}
    if output.register_view:
        df.createOrReplaceTempView(output.register_view)
        metadata["view"] = output.register_view
    if output.preview_rows:
        as_json = F.to_json(F.struct("*"), {"ignoreNullFields": "false"})
        rows = df.limit(output.preview_rows).select(as_json).collect()
        metadata["preview"] = [json.loads(row[0]) for row in rows]
    return metadata
