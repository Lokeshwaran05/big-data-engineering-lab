"""dlt connector: load a REST resource to Parquet with dlt, then read it with Spark.

Compared with rest_connector, dlt detects the pagination style, normalizes nested JSON into
child tables and keeps track of the schema. It uses the REST_* connection.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field, field_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import DltConnection, RestConnection
from connectors.rest_connector import check_path
from connectors.rest_connector import health_check as rest_health_check
from connectors.spark import DataFrameOutput, get_spark, publish

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class DltReadInput(DataFrameOutput):
    """Load one REST resource."""

    resource: str = Field(
        pattern=r"^[a-z][a-z0-9]*(_[a-z0-9]+)*$",
        description="Name for the loaded table, in snake_case.",
    )
    path: str = Field(description="Path below the configured base URL, e.g. users.")
    params: dict[str, str | int | float | bool] = Field(
        default_factory=dict, description="Query parameters."
    )
    records_path: str | None = Field(
        None, description="Where the list of records is, e.g. data.items. Detected if not set."
    )
    write_disposition: Literal["replace", "append"] = Field(
        "replace", description="replace discards earlier loads of this resource, append adds to it."
    )

    _check_path = field_validator("path")(check_path)


@connector_tool("dlt_health_check")
def health_check() -> ConnectorResult:
    """Check that dlt is installed and that the REST API it loads from answers."""
    import dlt

    result = rest_health_check()
    if not result.ok:
        raise ConnectionError(result.metadata["error"])
    return success(dlt_version=dlt.__version__, **result.metadata)


@connector_tool("dlt_read", DltReadInput)
def dlt_read(
    params: DltReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Load a REST resource with dlt and return the resulting table as a Spark DataFrame.

    Pagination is detected automatically. Nested lists become separate tables, listed in
    `metadata.tables`. `row_count` is the number of rows in the table, including earlier
    loads if appending.
    """
    os.environ.setdefault("RUNTIME__DLTHUB_TELEMETRY", "false")
    import dlt
    from dlt.sources.rest_api import rest_api_source

    settings = RestConnection.from_env()
    client: dict[str, Any] = {"base_url": settings.base_url}
    if settings.secret("token"):
        client["auth"] = {"type": "bearer", "token": settings.secret("token")}
    endpoint: dict[str, Any] = {"path": params.path.lstrip("/"), "params": params.params}
    if params.records_path:
        endpoint["data_selector"] = params.records_path

    data_dir = DltConnection.from_env().data_dir.resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    pipeline = dlt.pipeline(
        f"rest_{params.resource}",
        pipelines_dir=str(data_dir / "pipelines"),
        destination=dlt.destinations.filesystem(bucket_url=str(data_dir / "files")),
        dataset_name=params.resource,
    )
    source = rest_api_source(
        {"client": client, "resources": [{"name": params.resource, "endpoint": endpoint}]}
    )
    pipeline.run(
        source, loader_file_format="parquet", write_disposition=params.write_disposition
    ).raise_on_failed_jobs()

    tables = [table["name"] for table in pipeline.default_schema.data_tables()]
    if params.resource not in tables:
        raise ValueError("The API returned no records")
    folder = data_dir / "files" / params.resource / params.resource
    df = (spark or get_spark()).read.parquet(folder.as_posix())
    return success(row_count=df.count(), spark_df=df, tables=tables, **publish(df, params))
