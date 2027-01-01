"""Trino connector: read-only federated queries over JDBC."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import httpx

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import TrinoConnection
from connectors.jdbc import JdbcReadInput, jdbc_read
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@connector_tool("trino_health_check")
def health_check() -> ConnectorResult:
    """Check that the Trino coordinator is up and ready for queries. Does not start Spark."""
    response = httpx.get(f"{TrinoConnection.from_env().http_url}/v1/info", timeout=10)
    response.raise_for_status()
    info = response.json()
    if info.get("starting"):
        raise RuntimeError("Trino is still starting")
    return success(server_version=info["nodeVersion"]["version"])


@connector_tool("trino_read", JdbcReadInput)
def trino_read(
    params: JdbcReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Run a Trino query, which may join several systems, and load the result into Spark.

    Name tables as catalog.schema.table. Trino pushes filters down to each source, so put the
    joins and filters in `query`. Convert ARRAY, MAP and ROW columns to JSON or text there.
    """
    options = TrinoConnection.from_env().jdbc_options()
    return jdbc_read("trino", params, options, spark or get_spark())
