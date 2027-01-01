"""Inputs and logic shared by the local file and object storage connectors."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field

from connectors.base import ConnectorResult, success
from connectors.spark import DocumentOutput, ViewSource, publish, require_package, reshape

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

FileFormat = Literal["parquet", "orc", "avro", "json", "csv", "text"]


class FileReadInput(DocumentOutput):
    """Read files into Spark."""

    path: str = Field(min_length=1, description="File, folder or pattern such as sales/*.csv.")
    format: FileFormat = Field("parquet", description="File format. json means one object a line.")
    row_schema: str | None = Field(
        None,
        description="Columns as DDL, e.g. 'id INT, name STRING'. Without it csv and json are read "
        "twice, once to infer the types.",
    )


class FileWriteInput(ViewSource):
    """Write a view to files."""

    path: str = Field(min_length=1, description="Target folder.")
    format: FileFormat = Field("parquet", description="File format.")
    mode: Literal["append", "overwrite", "error"] = Field(
        "error",
        description="error fails if the folder has data, append adds files, overwrite deletes "
        "everything in the folder first.",
    )
    partition_by: list[str] = Field(
        default_factory=list, description="Columns to split into subfolders."
    )
    num_files: int | None = Field(
        None,
        ge=1,
        le=10_000,
        description="Number of files per partition folder at most. Use a large number to measure "
        "the cost of small files.",
    )


def read_files(spark: SparkSession, uri: str, params: FileReadInput) -> ConnectorResult:
    if params.format == "avro":
        require_package(spark, "avro")
    reader = spark.read.format(params.format)
    if params.format == "csv":
        reader = reader.option("header", "true").option("inferSchema", params.row_schema is None)
    if params.row_schema:
        reader = reader.schema(params.row_schema)
    source = reader.load(uri)
    files = len(source.inputFiles())
    df = reshape(source, params)
    return success(row_count=df.count(), spark_df=df, files=files, **publish(df, params))


def write_files(df: DataFrame, uri: str, params: FileWriteInput) -> ConnectorResult:
    if params.format == "avro":
        require_package(df.sparkSession, "avro")
    row_count = df.count()
    if params.num_files:
        df = df.repartition(params.num_files)
    writer = df.write.format(params.format).mode(params.mode)
    if params.partition_by:
        writer = writer.partitionBy(*params.partition_by)
    if params.format == "csv":
        writer = writer.option("header", "true")
    writer.save(uri)
    metadata: dict[str, Any] = {"path": params.path, "format": params.format}
    return success(row_count=row_count, **metadata)
