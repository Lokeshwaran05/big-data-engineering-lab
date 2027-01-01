"""Apache Ignite 2.x connector, using the thin JDBC driver.

The ignite-spark module was last released in 2022 for Spark 3, so its shared RDDs are not
available. Tables in Ignite still act as an in-memory cache shared between Spark jobs.
"""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import IgniteConnection
from connectors.jdbc import JdbcAppendInput, JdbcReadInput, jdbc_read, jdbc_source, jdbc_write
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@connector_tool("ignite_health_check")
def health_check() -> ConnectorResult:
    """Check that the Ignite client port accepts connections.

    This does not verify the credentials or that the cluster is active. Does not start Spark.
    """
    settings = IgniteConnection.from_env()
    with socket.create_connection((settings.host, settings.port), timeout=10):
        return success(port=settings.port)


@connector_tool("ignite_read", JdbcReadInput)
def ignite_read(
    params: JdbcReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read an Ignite SQL table or query result into a Spark DataFrame.

    Column names are upper case unless they were quoted when the table was created.
    """
    options = IgniteConnection.from_env().jdbc_options()
    return jdbc_read("ignite", params, options, spark or get_spark())


@connector_tool("ignite_write", JdbcAppendInput)
def ignite_write(
    params: JdbcAppendInput | dict[str, Any],
    *,
    df: DataFrame | None = None,
    spark: SparkSession | None = None,
) -> ConnectorResult:
    """Add rows to an Ignite table that already exists.

    Ignite tables need a primary key, which Spark cannot define, so create the table first.
    Rows whose key already exists cause an error.
    """
    df = jdbc_source(params, df, spark or get_spark())
    return jdbc_write("ignite", params, IgniteConnection.from_env().jdbc_options(), df)
