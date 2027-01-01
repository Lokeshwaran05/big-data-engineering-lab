"""Object storage connector for any S3-compatible store, using Spark's s3a:// filesystem.

Works with MinIO, SeaweedFS, AWS S3 and Apache Ozone (through its S3 gateway).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import S3Connection
from connectors.files import FileReadInput, FileWriteInput, read_files, write_files
from connectors.spark import get_spark, require_package, resolve_source

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def _prepare(spark: SparkSession, path: str) -> str:
    """Configure access to the bucket of ``bucket/key`` and return its s3a:// address."""
    require_package(spark, "s3")
    bucket, _, key = path.removeprefix("s3a://").removeprefix("s3://").partition("/")
    if not bucket or not key.strip("/"):
        raise ValueError("path must look like bucket/folder")
    settings = S3Connection.from_env()
    options = {
        "endpoint": settings.endpoint,
        "endpoint.region": settings.region,
        "access.key": settings.secret("access_key"),
        "secret.key": settings.secret("secret_key"),
        "path.style.access": "true",
        "connection.ssl.enabled": str(settings.endpoint.startswith("https")).lower(),
    }
    # Per-bucket settings leave any other S3 configuration of the session alone.
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    for name, value in options.items():
        hadoop.set(f"fs.s3a.bucket.{bucket}.{name}", value)
    return f"s3a://{bucket}/{key}"


@connector_tool("object_storage_health_check")
def health_check() -> ConnectorResult:
    """Check that the object store accepts the credentials, and list buckets.

    Does not start Spark.
    """
    import boto3
    from botocore.config import Config

    settings = S3Connection.from_env()
    client = boto3.client(
        "s3",
        endpoint_url=settings.endpoint,
        region_name=settings.region,
        aws_access_key_id=settings.secret("access_key"),
        aws_secret_access_key=settings.secret("secret_key"),
        config=Config(
            connect_timeout=10, retries={"max_attempts": 1}, s3={"addressing_style": "path"}
        ),
    )
    buckets = client.list_buckets().get("Buckets", [])
    return success(buckets=sorted(bucket["Name"] for bucket in buckets))


@connector_tool("object_storage_read", FileReadInput)
def object_storage_read(
    params: FileReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read files from S3-compatible storage into a Spark DataFrame.

    `path` is bucket/folder. `metadata.files` is the number of files read: many small files
    are slower than a few large ones.
    """
    spark = spark or get_spark()
    return read_files(spark, _prepare(spark, params.path), params)


@connector_tool("object_storage_write", FileWriteInput)
def object_storage_write(
    params: FileWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Write a Spark temp view to S3-compatible storage.

    `path` is bucket/folder, and the bucket must exist.
    """
    df = resolve_source(params.source_view, df)
    return write_files(df, _prepare(df.sparkSession, params.path), params)
