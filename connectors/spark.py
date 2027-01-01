"""Spark session creation and the DataFrame helpers shared by the connectors."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import logging
import os
import sys
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from pydantic import Field

from connectors.base import ConnectorResult, ToolInput, success
from connectors.connections import SparkSettings

if TYPE_CHECKING:
    import pyarrow as pa
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

APP_NAME = "lakehouse-agent-bench"


class SparkPackage(NamedTuple):
    coordinates: str
    check_class: str  # Loaded to find out whether the package is present.


# Only connectors that need a JVM package are listed. Versions are for Spark 4.3, Scala 2.13.
PACKAGES = {
    "postgres": SparkPackage("org.postgresql:postgresql:42.7.15", "org.postgresql.Driver"),
    "mysql": SparkPackage("com.mysql:mysql-connector-j:26.10.0", "com.mysql.cj.jdbc.Driver"),
    "clickhouse": SparkPackage(
        "com.clickhouse:clickhouse-jdbc:0.11.3", "com.clickhouse.jdbc.ClickHouseDriver"
    ),
    "trino": SparkPackage("io.trino:trino-jdbc:484", "io.trino.jdbc.TrinoDriver"),
    "ignite": SparkPackage(
        "org.apache.ignite:ignite-core:2.17.0", "org.apache.ignite.IgniteJdbcThinDriver"
    ),
    "mongodb": SparkPackage(
        "org.mongodb.spark:mongo-spark-connector_2.13:11.2.0",
        "com.mongodb.spark.sql.connector.MongoTableProvider",
    ),
    "neo4j": SparkPackage(
        "org.neo4j.connectors:spark:6.3.0-s_2.13",
        "org.neo4j.spark.DataSource",
    ),
    "avro": SparkPackage(
        "org.apache.spark:spark-avro_2.13:4.3.0", "org.apache.spark.sql.v2.avro.AvroDataSourceV2"
    ),
    "s3": SparkPackage(
        "org.apache.hadoop:hadoop-aws:3.5.0", "org.apache.hadoop.fs.s3a.S3AFileSystem"
    ),
    "kafka": SparkPackage(
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        "org.apache.spark.sql.kafka010.KafkaSourceProvider",
    ),
    "pulsar": SparkPackage(
        "io.streamnative.connectors:pulsar-spark-connector_2.13:4.1.1.0",
        "org.apache.spark.sql.pulsar.PulsarProvider",
    ),
}


class DataFrameOutput(ToolInput):
    """Options that let an agent see a result and pass it to another tool."""

    register_view: str | None = Field(
        None,
        pattern=r"^[A-Za-z_]\w*$",
        description="Register the result as this Spark temp view so later tools can use it.",
    )
    preview_rows: int = Field(
        0, ge=0, le=100, description="Number of sample rows to return in metadata.preview."
    )


class DocumentOutput(DataFrameOutput):
    """Output options for sources with nested data."""

    explode: str | None = Field(
        None, description="Array column to expand into one row per element, applied first."
    )
    flatten: bool = Field(
        False, description="Turn nested fields into top-level columns, e.g. address_city."
    )


class ViewSource(ToolInput):
    """Base for tools that write a Spark temp view to another system."""

    source_view: str | None = Field(
        None, description="Spark temp view to write, e.g. one made with register_view."
    )


def add_packages(*connectors: str) -> None:
    """Make the next Spark session in this process load the packages of these connectors.

    Without arguments, uses ``SPARK_CONNECTORS``. ``get_spark`` does this for you. Call it
    yourself before creating a session another way, because packages cannot be added once
    Spark is running.
    """
    names = connectors or [
        name.strip() for name in SparkSettings.from_env().connectors.split(",") if name.strip()
    ]
    unknown = sorted(set(names) - set(PACKAGES))
    if unknown:
        raise ValueError(f"No Spark package for {unknown}. Choose from {sorted(PACKAGES)}")
    arguments = os.environ.get("PYSPARK_SUBMIT_ARGS") or "pyspark-shell"
    if names and "--packages" not in arguments:
        packages = ",".join(PACKAGES[name].coordinates for name in names)
        os.environ["PYSPARK_SUBMIT_ARGS"] = f"--packages {packages} {arguments}"


def require_package(spark: SparkSession, connector: str) -> None:
    """Fail with instructions if the session was started without a connector's package."""
    loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    try:
        loader.loadClass(PACKAGES[connector].check_class)
    except Exception as exc:
        raise RuntimeError(
            f"This Spark session was started without the {connector} package. Add "
            f"'{connector}' to SPARK_CONNECTORS and restart the Python process."
        ) from exc


def _workspace_session(workspace: Path) -> SparkSession:
    """Create the session with ``get_spark_session()`` from ``spark_session_manager.py``."""
    path = workspace / "spark_session_manager.py"
    if not path.is_file():
        raise FileNotFoundError(f"SPARK_WORKSPACE_DIR has no spark_session_manager.py: {path}")
    spec = importlib.util.spec_from_file_location("spark_session_manager", path)
    manager = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(manager)
    # Its status messages would corrupt tool servers that talk over stdout, and the check marks
    # in them crash Windows consoles that are not UTF-8.
    with contextlib.redirect_stdout(io.StringIO()) as messages:
        session = manager.get_spark_session(app_name=APP_NAME)
    logger.info("Spark session from %s\n%s", path, messages.getvalue())
    return session


def get_spark() -> SparkSession:
    """Return the active Spark session, or create one with the ``SPARK_CONNECTORS`` packages.

    New sessions come from the session manager in ``SPARK_WORKSPACE_DIR`` if that is set.
    Otherwise a plain session is built, which is what CI uses.
    """
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    add_packages()
    settings = SparkSettings.from_env()
    if settings.workspace_dir:
        return _workspace_session(settings.workspace_dir)

    builder = SparkSession.builder.appName(APP_NAME).master(settings.master)
    if settings.master.startswith("local"):
        # Workers on this machine must use this Python, not a stale PYSPARK_PYTHON or the
        # Microsoft Store "python3" stub.
        os.environ["PYSPARK_PYTHON"] = sys.executable
        # Spark rejects machine names containing "_", and local mode needs no network access.
        builder = builder.config("spark.driver.host", "localhost").config(
            "spark.driver.bindAddress", "127.0.0.1"
        )
    return builder.getOrCreate()


def publish(df: DataFrame, output: DataFrameOutput) -> dict[str, Any]:
    """Apply the output options and return the metadata describing the DataFrame."""
    from pyspark.sql import functions as F

    metadata: dict[str, Any] = {"columns": dict(df.dtypes)}
    if output.register_view:
        df.createOrReplaceTempView(output.register_view)
        metadata["view"] = output.register_view
    if output.preview_rows:
        as_json = F.to_json(F.struct("*"), {"ignoreNullFields": "false"})
        rows = df.limit(output.preview_rows).select(as_json).collect()
        metadata["preview"] = [json.loads(row[0]) for row in rows]
    return metadata


def reshape(df: DataFrame, output: DocumentOutput) -> DataFrame:
    """Apply the ``explode`` and ``flatten`` options."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType

    if output.explode:
        df = df.withColumn(output.explode, F.explode_outer(_column(output.explode)))
    while output.flatten and any(isinstance(f.dataType, StructType) for f in df.schema):
        columns = []
        for field in df.schema:
            if isinstance(field.dataType, StructType):
                columns += [
                    _column(field.name).getField(child).alias(f"{field.name}_{child}")
                    for child in field.dataType.names
                ]
            else:
                columns.append(_column(field.name))
        df = df.select(columns)
    return df


def _column(name: str):
    from pyspark.sql import functions as F

    return F.col("`" + name.replace("`", "``") + "`")


def _as_text(value: Any) -> str | None:
    return value if value is None or isinstance(value, str) else json.dumps(value, default=str)


def rows_to_arrow(rows: list[dict[str, Any]]) -> pa.Table:
    """Build an Arrow table from dicts that may have different keys or mixed types.

    Columns whose values have no common type become JSON strings, so no data is dropped.
    """
    import pyarrow as pa

    names = dict.fromkeys(name for row in rows for name in row)
    columns = {}
    for name in names:
        values = [row.get(name) for row in rows]
        try:
            column = pa.array(values)
        except (pa.ArrowException, TypeError, ValueError, OverflowError):
            column = None
        if column is None or isinstance(column.type, pa.BaseExtensionType):
            column = pa.array([_as_text(value) for value in values])
        elif pa.types.is_null(column.type):
            column = column.cast(pa.string())
        columns[name] = column
    return pa.table(columns)


def rows_to_df(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    """Load rows fetched by a Python client into Spark."""
    if not rows:
        return spark.range(0).select()  # No rows means no known columns.
    return spark.createDataFrame(rows_to_arrow(rows))


def rows_result(
    rows: list[dict[str, Any]],
    output: DataFrameOutput,
    spark: SparkSession | None = None,
    **metadata: Any,
) -> ConnectorResult:
    """Turn rows fetched by a Python client into the standard result."""
    df = rows_to_df(spark or get_spark(), rows)
    if isinstance(output, DocumentOutput):
        df = reshape(df, output)
    return success(row_count=len(rows), spark_df=df, **metadata, **publish(df, output))


def json_safe(row: dict[str, Any]) -> dict[str, Any]:
    """Convert dates, decimals and similar values to strings for JSON-based systems."""
    return json.loads(json.dumps(row, default=str))


def resolve_source(
    source_view: str | None, df: DataFrame | None, spark: SparkSession | None = None
) -> DataFrame:
    """Return the DataFrame to write, from a view name (agents) or directly (Python)."""
    if (source_view is None) == (df is None):
        raise ValueError("source_view is required")
    return df if df is not None else (spark or get_spark()).table(source_view)


def iter_batches(df: DataFrame, size: int) -> Iterator[list[dict[str, Any]]]:
    """Stream a DataFrame through the driver as lists of dicts, for Python client sinks."""
    yield from batched((row.asDict(recursive=True) for row in df.toLocalIterator()), size)


def batched(items: Iterable[Any], size: int) -> Iterator[list[Any]]:
    batch = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch
