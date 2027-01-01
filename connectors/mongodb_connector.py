"""MongoDB connector, using the official Spark connector."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field, field_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import MongoDBConnection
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


class MongoReadInput(DocumentOutput):
    """Read a collection."""

    collection: str = Field(min_length=1, description="Collection to read.")
    pipeline: list[dict[str, Any]] = Field(
        default_factory=list,
        description='Aggregation stages MongoDB runs first, e.g. [{"$match": {"active": true}}].',
    )

    @field_validator("pipeline")
    @classmethod
    def _read_only(cls, pipeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if any(stage in ("$out", "$merge") for entry in pipeline for stage in entry):
            raise ValueError("$out and $merge write data and are not allowed in a read")
        return pipeline


class MongoWriteInput(ViewSource):
    """Write a view to a collection."""

    collection: str = Field(min_length=1, description="Target collection.")
    mode: Literal["append", "overwrite"] = Field(
        "append",
        description="append adds documents and replaces those with the same _id. overwrite drops "
        "the collection first.",
    )


def _options(collection: str) -> dict[str, str]:
    settings = MongoDBConnection.from_env()
    return {
        "connection.uri": settings.full_uri(),
        "database": settings.database,
        "collection": collection,
    }


@connector_tool("mongodb_health_check")
def health_check() -> ConnectorResult:
    """Check that MongoDB is reachable and list its collections. Does not start Spark."""
    import pymongo

    settings = MongoDBConnection.from_env()
    with pymongo.MongoClient(settings.full_uri(), serverSelectionTimeoutMS=10_000) as client:
        collections = sorted(client[settings.database].list_collection_names())
        return success(
            server_version=client.server_info()["version"],
            database=settings.database,
            collections=collections,
        )


@connector_tool("mongodb_read", MongoReadInput)
def mongodb_read(
    params: MongoReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a MongoDB collection into a Spark DataFrame.

    The schema is inferred from a sample of 1000 documents. Put filters in `pipeline` to move
    less data. Use `explode` and `flatten` to turn nested documents into table rows.
    """
    spark = spark or get_spark()
    require_package(spark, "mongodb")
    df = (
        spark.read.format("mongodb")
        .options(**_options(params.collection))
        .option("aggregation.pipeline", json.dumps(params.pipeline))
        .load()
    )
    df = reshape(df, params)
    return success(row_count=df.count(), spark_df=df, **publish(df, params))


@connector_tool("mongodb_write", MongoWriteInput)
def mongodb_write(
    params: MongoWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Write the rows of a Spark temp view to a MongoDB collection, one document per row."""
    df = resolve_source(params.source_view, df)
    require_package(df.sparkSession, "mongodb")
    row_count = df.count()
    df.write.format("mongodb").options(**_options(params.collection)).mode(params.mode).save()
    return success(row_count=row_count, collection=params.collection, mode=params.mode)
