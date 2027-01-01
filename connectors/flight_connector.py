"""Arrow Flight connector: columnar data over gRPC without row conversion."""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from pydantic import Field, model_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import FlightConnection
from connectors.spark import DataFrameOutput, ViewSource, get_spark, publish, resolve_source

if TYPE_CHECKING:
    from pyarrow import flight
    from pyspark.sql import DataFrame, SparkSession


class FlightReadInput(DataFrameOutput):
    """Read a dataset. Provide exactly one of ``path`` or ``command``."""

    path: str | None = Field(None, description="Dataset name, as listed by flight_health_check.")
    command: str | None = Field(
        None, description="Command the server understands, often a SQL query."
    )
    parallel_streams: int = Field(4, ge=1, le=64, description="Streams read at the same time.")

    @model_validator(mode="after")
    def _one_source(self) -> FlightReadInput:
        if (self.path is None) == (self.command is None):
            raise ValueError("provide exactly one of 'path' or 'command'")
        return self


class FlightWriteInput(ViewSource):
    """Send a view to the server."""

    path: str = Field(min_length=1, description="Dataset name to write.")


@contextmanager
def _connect() -> Iterator[tuple[flight.FlightClient, flight.FlightCallOptions]]:
    from pyarrow import flight

    settings = FlightConnection.from_env()
    token = settings.secret("token")
    headers = [(b"authorization", f"Bearer {token}".encode())] if token else []
    with flight.connect(settings.uri) as client:
        yield client, flight.FlightCallOptions(timeout=300, headers=headers)


@connector_tool("flight_health_check")
def health_check() -> ConnectorResult:
    """Check that the Arrow Flight server is reachable, and list its datasets."""
    with _connect() as (client, options):
        names = [
            "/".join(part.decode() for part in info.descriptor.path)
            for info in client.list_flights(options=options)
            if info.descriptor.path
        ]
    return success(datasets=sorted(names))


@connector_tool("flight_read", FlightReadInput)
def flight_read(
    params: FlightReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a dataset from an Arrow Flight server into a Spark DataFrame.

    If the server splits the data, the parts are read in parallel. The data must fit in the
    driver's memory.
    """
    import pyarrow as pa
    from pyarrow import flight

    if params.path is not None:
        descriptor = flight.FlightDescriptor.for_path(*params.path.split("/"))
    else:
        descriptor = flight.FlightDescriptor.for_command(params.command.encode())
    with _connect() as (client, options):
        endpoints = client.get_flight_info(descriptor, options).endpoints
        with ThreadPoolExecutor(params.parallel_streams) as pool:
            # All parts are read from the configured server, so the token goes nowhere else.
            tables = list(
                pool.map(lambda part: client.do_get(part.ticket, options).read_all(), endpoints)
            )
    if not tables:
        raise ValueError("The server returned no data streams for this request")
    table = pa.concat_tables(tables)
    df = (spark or get_spark()).createDataFrame(table)
    return success(
        row_count=table.num_rows,
        spark_df=df,
        streams=len(endpoints),
        bytes=table.nbytes,
        **publish(df, params),
    )


@connector_tool("flight_write", FlightWriteInput)
def flight_write(
    params: FlightWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Send a Spark temp view to an Arrow Flight server as columnar batches."""
    from pyarrow import flight

    table = resolve_source(params.source_view, df).toArrow()
    descriptor = flight.FlightDescriptor.for_path(*params.path.split("/"))
    with _connect() as (client, options):
        writer, reader = client.do_put(descriptor, table.schema, options)
        with writer:
            writer.write_table(table)
            writer.done_writing()
            while reader.read() is not None:  # Wait for the server to finish, or report an error.
                pass
    return success(row_count=table.num_rows, bytes=table.nbytes, path=params.path)
