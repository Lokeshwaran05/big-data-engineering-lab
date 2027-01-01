"""Local filesystem connector: the baseline for disk and serialization cost."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import FilesConnection
from connectors.files import FileReadInput, FileWriteInput, read_files, write_files
from connectors.spark import get_spark, resolve_source

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@connector_tool("filesystem_health_check")
def health_check() -> ConnectorResult:
    """Check that the data folder exists, and list what is directly inside it."""
    base = FilesConnection.from_env().base_dir.resolve()
    if not base.is_dir():
        raise FileNotFoundError(f"FILES_BASE_DIR does not exist: {base}")
    return success(base_dir=base.as_posix(), entries=sorted(item.name for item in base.iterdir()))


@connector_tool("filesystem_read", FileReadInput)
def filesystem_read(
    params: FileReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read Parquet, ORC, Avro, JSON, CSV or text files into a Spark DataFrame.

    `path` is relative to the data folder, and files outside it cannot be read.
    """
    path = FilesConnection.from_env().resolve(params.path)
    return read_files(spark or get_spark(), path.as_posix(), params)


@connector_tool("filesystem_write", FileWriteInput)
def filesystem_write(
    params: FileWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Write a Spark temp view as Parquet, ORC, Avro, JSON, CSV or text files.

    `path` is a folder relative to the data folder.
    """
    settings = FilesConnection.from_env()
    path = settings.resolve(params.path)
    if path == settings.base_dir.resolve():
        raise ValueError("path must be a folder inside the data folder, not the folder itself")
    return write_files(resolve_source(params.source_view, df), path.as_posix(), params)
