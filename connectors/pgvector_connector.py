"""pgvector connector: vector search in PostgreSQL, using the POSTGRES_* connection."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg import sql

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import PostgresConnection
from connectors.spark import resolve_source, rows_result
from connectors.vectors import VectorSearchInput, VectorWriteInput, vector_batches

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def _connect() -> psycopg.Connection:
    return psycopg.connect(**PostgresConnection.from_env().psycopg_kwargs())


@connector_tool("pgvector_health_check")
def health_check() -> ConnectorResult:
    """Check that PostgreSQL is reachable and has the pgvector extension available."""
    with _connect() as connection:
        row = connection.execute(
            "SELECT default_version, installed_version FROM pg_available_extensions "
            "WHERE name = 'vector'"
        ).fetchone()
    if row is None:
        raise RuntimeError("The pgvector extension is not installed on this PostgreSQL server")
    return success(available_version=row[0], enabled=row[1] is not None)


@connector_tool("pgvector_write", VectorWriteInput)
def pgvector_write(
    params: VectorWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Insert or replace the rows of a Spark temp view as vectors in PostgreSQL.

    A missing table is created with the columns id, embedding and metadata (JSON with the
    other columns). All rows are written in one transaction.
    """
    df = resolve_source(params.source_view, df)
    table = sql.Identifier(params.collection)
    count = 0
    with _connect() as connection, connection.cursor() as cursor:
        for batch in vector_batches(df, params):
            if count == 0:
                enabled = cursor.execute("SELECT 1 FROM pg_extension WHERE extname = 'vector'")
                if enabled.fetchone() is None:
                    cursor.execute("CREATE EXTENSION vector")
                cursor.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {} (id text PRIMARY KEY, "
                        "embedding vector({}) NOT NULL, metadata jsonb NOT NULL)"
                    ).format(table, sql.Literal(len(batch[0].vector)))
                )
            cursor.executemany(
                sql.SQL(
                    "INSERT INTO {} VALUES (%s, %s::vector, %s::jsonb) ON CONFLICT (id) "
                    "DO UPDATE SET embedding = excluded.embedding, metadata = excluded.metadata"
                ).format(table),
                [(r.id, json.dumps(r.vector), json.dumps(r.metadata)) for r in batch],
            )
            count += len(batch)
    return success(row_count=count, collection=params.collection)


@connector_tool("pgvector_search", VectorSearchInput)
def pgvector_search(
    params: VectorSearchInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Find the vectors most similar to a query vector in PostgreSQL.

    Returns the id, cosine similarity (`score`, higher is closer) and stored columns. The
    search is exact; add an HNSW index to the table if it becomes slow.
    """
    vector = json.dumps(params.vector)
    with _connect() as connection:
        found = connection.execute(
            sql.SQL(
                "SELECT id, 1 - (embedding <=> %s::vector), metadata FROM {} "
                "ORDER BY embedding <=> %s::vector LIMIT %s"
            ).format(sql.Identifier(params.collection)),
            (vector, vector, params.limit),
        ).fetchall()
    rows = [{"id": id_, "score": score, **metadata} for id_, score, metadata in found]
    return rows_result(rows, params, spark)
