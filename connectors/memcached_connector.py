"""Memcached connector: a simple cache for dimension lookups."""

from __future__ import annotations

import json
import socket
from contextlib import closing
from typing import TYPE_CHECKING, Any

from pydantic import Field

from connectors.base import ConnectorResult, ToolInput, connector_tool, success
from connectors.connections import MemcachedConnection
from connectors.spark import ViewSource, iter_batches, resolve_source

if TYPE_CHECKING:
    from pymemcache.client.base import Client
    from pyspark.sql import DataFrame

_MAX_TTL = 30 * 24 * 3600  # Memcached treats anything longer as a calendar timestamp.


class MemcachedWriteInput(ViewSource):
    """Cache given entries, or every row of a view."""

    entries: dict[str, str] | None = Field(None, description="Keys and values to cache.")
    key_column: str | None = Field(
        None, description="With source_view: the column whose value becomes the key."
    )
    ttl_seconds: int = Field(0, ge=0, le=_MAX_TTL, description="Expiry. 0 means no expiry.")


class MemcachedReadInput(ToolInput):
    """Look up keys."""

    keys: list[str] = Field(min_length=1, max_length=1000, description="Keys to look up.")


def _client() -> Client:
    from pymemcache.client.base import Client

    settings = MemcachedConnection.from_env()
    # The client only tries the first address of a name, which fails where "localhost" means
    # IPv6 first but the server listens on IPv4. Find an address that answers.
    address = (settings.host, settings.port)
    with socket.create_connection(address, timeout=settings.timeout) as probe:
        address = probe.getpeername()[:2]
    return Client(
        address,
        connect_timeout=settings.timeout,
        timeout=settings.timeout,
        key_prefix=settings.key_prefix.encode(),
        encoding="utf-8",
    )


@connector_tool("memcached_health_check")
def health_check() -> ConnectorResult:
    """Check that Memcached is reachable."""
    with closing(_client()) as client:
        return success(server_version=client.version().decode())


@connector_tool("memcached_write", MemcachedWriteInput)
def memcached_write(
    params: MemcachedWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Cache values in Memcached. Provide `entries`, or `source_view` with `key_column`.

    From a view, each row is stored as a JSON object, which suits small dimension tables.
    Keys must not contain spaces. Memcached may evict entries at any time.
    """
    from_rows = params.source_view is not None or df is not None
    if from_rows == (params.entries is not None) or from_rows != (params.key_column is not None):
        raise ValueError("provide either 'entries', or 'source_view' with 'key_column'")
    if from_rows:
        batches = (
            {str(row[params.key_column]): json.dumps(row, default=str) for row in rows}
            for rows in iter_batches(resolve_source(params.source_view, df), 1000)
        )
    else:
        batches = [params.entries]
    count = 0
    with closing(_client()) as client:
        for batch in batches:
            failed = client.set_many(batch, expire=params.ttl_seconds, noreply=False)
            if failed:
                raise RuntimeError(f"Memcached rejected {len(failed)} keys, e.g. {failed[0]!r}")
            count += len(batch)
    return success(row_count=count)


@connector_tool("memcached_read", MemcachedReadInput)
def memcached_read(params: MemcachedReadInput | dict[str, Any]) -> ConnectorResult:
    """Look up keys in Memcached. Found values are in `metadata.values`.

    Missing keys are listed in `metadata.missing` and are not an error.
    """
    with closing(_client()) as client:
        found = {key: value.decode() for key, value in client.get_many(params.keys).items()}
    missing = [key for key in params.keys if key not in found]
    return success(row_count=len(found), values=found, missing=missing)
