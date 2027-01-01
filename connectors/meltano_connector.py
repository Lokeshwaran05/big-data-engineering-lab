"""Meltano connector: run a Singer tap from a Meltano project and load its records.

Meltano has many pinned dependencies, so install it in its own environment, e.g. with
``uv tool install meltano``, rather than next to this package.
"""

from __future__ import annotations

import json
import subprocess
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import MeltanoConnection
from connectors.spark import DocumentOutput, rows_result

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class MeltanoReadInput(DocumentOutput):
    """Run a tap and read one of its streams."""

    tap: str = Field(
        pattern=r"^[a-z][a-z0-9_-]*$",
        description="Extractor already added to the project, e.g. tap-github.",
    )
    stream: str = Field(min_length=1, description="Stream to return, e.g. issues.")


def _run(*arguments: str) -> str:
    settings = MeltanoConnection.from_env()
    if not settings.project_dir.is_dir():
        raise FileNotFoundError(f"MELTANO_PROJECT_DIR does not exist: {settings.project_dir}")
    completed = subprocess.run(
        [settings.executable, *arguments],
        cwd=settings.project_dir,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=settings.timeout,
    )
    if completed.returncode:
        raise RuntimeError(f"Meltano failed: {completed.stderr.strip()[-800:]}")
    return completed.stdout


@connector_tool("meltano_health_check")
def health_check() -> ConnectorResult:
    """Check that Meltano is installed and the project folder exists. Does not start Spark."""
    return success(version=_run("--version").strip())


@connector_tool("meltano_read", MeltanoReadInput)
def meltano_read(
    params: MeltanoReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Run a Meltano extractor and load one of its streams into a Spark DataFrame.

    The extractor must already be added to and configured in the Meltano project. Every
    selected stream is extracted, so select only what you need there.
    """
    rows, streams = [], set()
    for line in _run("invoke", params.tap).splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue  # Some taps print log lines between the messages.
        if isinstance(message, dict) and message.get("type") in ("SCHEMA", "RECORD"):
            streams.add(message["stream"])
            if message["type"] == "RECORD" and message["stream"] == params.stream:
                rows.append(message["record"])
    if params.stream not in streams:
        raise ValueError(f"No stream {params.stream!r}. The tap produced: {sorted(streams)}")
    return rows_result(rows, params, spark, streams=sorted(streams))
