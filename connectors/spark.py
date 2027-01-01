"""Spark session creation and the DataFrame options shared by the read tools."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import logging
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ToolInput
from connectors.connections import SparkSettings

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

APP_NAME = "lakehouse-agent-bench"
POSTGRES_JDBC_PACKAGE = "org.postgresql:postgresql:42.7.15"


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


def add_postgres_driver() -> None:
    """Make the next Spark session in this process include the PostgreSQL JDBC driver.

    ``get_spark`` does this for you. Call it yourself before creating a session another way,
    because packages cannot be added once Spark is running.
    """
    arguments = os.environ.get("PYSPARK_SUBMIT_ARGS") or "pyspark-shell"
    if "--packages" not in arguments:
        os.environ["PYSPARK_SUBMIT_ARGS"] = f"--packages {POSTGRES_JDBC_PACKAGE} {arguments}"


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
    """Return the active Spark session, or create one that includes the PostgreSQL driver.

    New sessions come from the session manager in ``SPARK_WORKSPACE_DIR`` if that is set.
    Otherwise a plain session is built, which is what CI uses.
    """
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    add_postgres_driver()
    settings = SparkSettings.from_env()
    if settings.workspace_dir:
        return _workspace_session(settings.workspace_dir)

    # Without this, Windows workers can resolve to the Microsoft Store "python3" stub.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = SparkSession.builder.appName(APP_NAME).master(settings.master)
    if settings.master.startswith("local"):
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
