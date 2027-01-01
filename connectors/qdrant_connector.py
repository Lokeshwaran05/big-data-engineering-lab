"""Qdrant vector database connector."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import QdrantConnection
from connectors.spark import resolve_source, rows_result
from connectors.vectors import VectorSearchInput, VectorWriteInput, vector_batches

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from qdrant_client import QdrantClient

_ID_FIELD = "_source_id"


def _client() -> QdrantClient:
    from qdrant_client import QdrantClient

    settings = QdrantConnection.from_env()
    return QdrantClient(url=settings.url, api_key=settings.secret("api_key") or None, timeout=30)


def _point_id(record_id: str) -> str:
    """Qdrant only accepts integers and UUIDs, so derive a stable UUID from any id."""
    return str(uuid.uuid5(uuid.NAMESPACE_OID, record_id))


@connector_tool("qdrant_health_check")
def health_check() -> ConnectorResult:
    """Check that Qdrant is reachable and list its collections. Does not start Spark."""
    client = _client()
    try:
        collections = client.get_collections().collections
        return success(collections=sorted(item.name for item in collections))
    finally:
        client.close()


@connector_tool("qdrant_write", VectorWriteInput)
def qdrant_write(
    params: VectorWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Insert or replace the rows of a Spark temp view as vectors in a Qdrant collection.

    A missing collection is created for cosine similarity. Other columns are kept as payload.
    """
    from qdrant_client import models

    df = resolve_source(params.source_view, df)
    count = 0
    client = _client()
    try:
        exists = client.collection_exists(params.collection)
        for batch in vector_batches(df, params):
            if not exists:
                config = models.VectorParams(
                    size=len(batch[0].vector), distance=models.Distance.COSINE
                )
                client.create_collection(params.collection, vectors_config=config)
                exists = True
            points = [
                models.PointStruct(
                    id=_point_id(record.id),
                    vector=record.vector,
                    payload={**record.metadata, _ID_FIELD: record.id},
                )
                for record in batch
            ]
            client.upsert(params.collection, points=points, wait=True)
            count += len(points)
    finally:
        client.close()
    return success(row_count=count, collection=params.collection)


@connector_tool("qdrant_search", VectorSearchInput)
def qdrant_search(
    params: VectorSearchInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Find the vectors most similar to a query vector in Qdrant.

    Returns the id, cosine similarity (`score`, higher is closer) and stored columns.
    """
    client = _client()
    try:
        points = client.query_points(
            params.collection, query=params.vector, limit=params.limit, with_payload=True
        ).points
    finally:
        client.close()
    rows = []
    for point in points:
        payload = dict(point.payload or {})
        rows.append({"id": payload.pop(_ID_FIELD, str(point.id)), "score": point.score, **payload})
    return rows_result(rows, params, spark)
