"""Inputs and helpers shared by the vector database connectors."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, NamedTuple

from pydantic import Field

from connectors.spark import DataFrameOutput, ViewSource, iter_batches, json_safe

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_COLLECTION = Field(
    pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
    max_length=63,
    description="Collection name (a table for pgvector).",
)


class VectorWriteInput(ViewSource):
    """Insert or replace vectors."""

    collection: str = _COLLECTION
    id_column: str = Field("id", description="Column with the unique id of each row.")
    vector_column: str = Field("embedding", description="Array column holding the vector.")


class VectorSearchInput(DataFrameOutput):
    """Find the nearest vectors."""

    collection: str = _COLLECTION
    vector: list[float] = Field(
        min_length=1, description="Query vector, from the same model as the stored vectors."
    )
    limit: int = Field(10, ge=1, le=1000, description="Number of results.")


class VectorRecord(NamedTuple):
    id: str
    vector: list[float]
    metadata: dict[str, Any]


def vector_batches(
    df: DataFrame, params: VectorWriteInput, size: int = 500
) -> Iterator[list[VectorRecord]]:
    """Split rows into an id, a vector and the remaining columns as metadata."""
    missing = {params.id_column, params.vector_column} - set(df.columns)
    if missing:
        raise ValueError(f"Columns not in the source: {sorted(missing)}")
    for rows in iter_batches(df, size):
        batch = []
        for row in rows:
            record_id = row.pop(params.id_column)
            vector = row.pop(params.vector_column)
            if record_id is None or not vector:
                raise ValueError("every row needs an id and a vector")
            batch.append(
                VectorRecord(str(record_id), [float(value) for value in vector], json_safe(row))
            )
        yield batch
