"""Milvus vector database connector."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import MilvusConnection
from connectors.spark import resolve_source, rows_result
from connectors.vectors import VectorSearchInput, VectorWriteInput, vector_batches

if TYPE_CHECKING:
    from pymilvus import MilvusClient
    from pyspark.sql import DataFrame, SparkSession


def _client() -> MilvusClient:
    from pymilvus import MilvusClient

    settings = MilvusConnection.from_env()
    return MilvusClient(uri=settings.uri, token=settings.secret("token"), timeout=30)


@connector_tool("milvus_health_check")
def health_check() -> ConnectorResult:
    """Check that Milvus is reachable and list its collections. Does not start Spark."""
    client = _client()
    try:
        return success(collections=sorted(client.list_collections()))
    finally:
        client.close()


@connector_tool("milvus_write", VectorWriteInput)
def milvus_write(
    params: VectorWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Insert or replace the rows of a Spark temp view as vectors in a Milvus collection.

    A missing collection is created for cosine similarity. Other columns are kept as fields.
    """
    df = resolve_source(params.source_view, df)
    count = 0
    client = _client()
    try:
        exists = client.has_collection(params.collection)
        for batch in vector_batches(df, params):
            if not exists:
                client.create_collection(
                    params.collection,
                    dimension=len(batch[0].vector),
                    id_type="string",
                    max_length=512,
                    metric_type="COSINE",
                    consistency_level="Strong",
                )
                exists = True
            rows = [
                {**record.metadata, "id": record.id, "vector": record.vector} for record in batch
            ]
            client.upsert(params.collection, rows)
            count += len(rows)
    finally:
        client.close()
    return success(row_count=count, collection=params.collection)


@connector_tool("milvus_search", VectorSearchInput)
def milvus_search(
    params: VectorSearchInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Find the vectors most similar to a query vector in Milvus.

    Returns the id, cosine similarity (`score`, higher is closer) and stored columns.
    """
    client = _client()
    try:
        hits = client.search(
            params.collection, data=[params.vector], limit=params.limit, output_fields=["*"]
        )[0]
        rows = []
        for hit in hits:
            entity = {k: v for k, v in hit["entity"].items() if k not in ("id", "vector")}
            rows.append({"id": hit["id"], "score": hit["distance"], **entity})
    finally:
        client.close()
    return rows_result(rows, params, spark)
