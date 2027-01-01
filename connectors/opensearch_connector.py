"""OpenSearch and Elasticsearch connector, using the REST API with scroll pagination.

The Spark connectors for both lag behind Spark releases, so this uses the Python client. Rows
pass through the Spark driver process.
"""

from __future__ import annotations

import itertools
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import OpenSearchConnection
from connectors.spark import (
    DocumentOutput,
    ViewSource,
    iter_batches,
    json_safe,
    resolve_source,
    rows_result,
)

if TYPE_CHECKING:
    from opensearchpy import OpenSearch
    from pyspark.sql import DataFrame, SparkSession


class OpenSearchReadInput(DocumentOutput):
    """Read documents from an index."""

    index: str = Field(min_length=1, description="Index name or pattern, e.g. logs-2024-*.")
    query: dict[str, Any] = Field(
        default_factory=lambda: {"match_all": {}},
        description='Query DSL, e.g. {"term": {"level": "error"}}.',
    )
    fields: list[str] = Field(
        default_factory=list, description="Fields to return. Empty returns all of them."
    )
    max_rows: int = Field(
        100_000, ge=1, le=5_000_000, description="Stop after this many documents."
    )
    scroll_size: int = Field(1000, ge=1, le=10_000, description="Documents per request.")


class OpenSearchWriteInput(ViewSource):
    """Write a view to an index."""

    index: str = Field(min_length=1, description="Target index. Created if missing.")
    id_column: str | None = Field(
        None,
        description="Column used as document id, so repeating the write replaces documents "
        "instead of duplicating them.",
    )


def _client() -> OpenSearch:
    from opensearchpy import OpenSearch

    settings = OpenSearchConnection.from_env()
    return OpenSearch(
        settings.url,
        http_auth=(settings.user, settings.secret()) if settings.user else None,
        verify_certs=settings.verify_certs,
        timeout=30,
    )


@connector_tool("opensearch_health_check")
def health_check() -> ConnectorResult:
    """Check that OpenSearch or Elasticsearch is reachable and its cluster is not red."""
    with _client() as client:
        version = client.info()["version"]
        health = client.cluster.health()
    if health["status"] == "red":
        raise RuntimeError("Cluster status is red: some data is unavailable")
    return success(
        distribution=version.get("distribution", "elasticsearch"),
        server_version=version["number"],
        cluster_status=health["status"],
    )


@connector_tool("opensearch_read", OpenSearchReadInput)
def opensearch_read(
    params: OpenSearchReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read documents from OpenSearch or Elasticsearch into a Spark DataFrame.

    Filter with `query` to move less data. `metadata.truncated` is true if `max_rows` stopped
    the read early. The document id is in the `_id` column.
    """
    from opensearchpy.helpers import scan

    body: dict[str, Any] = {"query": params.query}
    if params.fields:
        body["_source"] = params.fields
    with _client() as client:
        hits = scan(client, index=params.index, query=body, size=params.scroll_size)
        rows = [
            {"_id": hit["_id"], **hit["_source"]}
            for hit in itertools.islice(hits, params.max_rows + 1)
        ]
        hits.close()
    truncated = len(rows) > params.max_rows
    return rows_result(rows[: params.max_rows], params, spark, truncated=truncated)


@connector_tool("opensearch_write", OpenSearchWriteInput)
def opensearch_write(
    params: OpenSearchWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Index the rows of a Spark temp view in OpenSearch or Elasticsearch."""
    from opensearchpy.helpers import bulk

    df = resolve_source(params.source_view, df)
    count = 0
    with _client() as client:
        for rows in iter_batches(df, 1000):
            actions = []
            for row in rows:
                action = {"_index": params.index, "_source": json_safe(row)}
                if params.id_column:
                    action["_id"] = str(row[params.id_column])
                actions.append(action)
            count += bulk(client, actions)[0]
        client.indices.refresh(index=params.index)  # Make the documents searchable now.
    return success(row_count=count, index=params.index)
