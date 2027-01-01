"""Valkey and DragonflyDB connector. Both speak the Redis protocol."""

from __future__ import annotations

from typing import Any

from connectors.base import ConnectorResult, connector_tool
from connectors.connections import ValkeyConnection
from connectors.redis_connector import RedisReadInput, RedisWriteInput, ping, read_key, write_key


@connector_tool("valkey_health_check")
def health_check() -> ConnectorResult:
    """Check that Valkey or DragonflyDB is reachable and accepts the credentials."""
    return ping(ValkeyConnection.from_env())


@connector_tool("valkey_write", RedisWriteInput)
def valkey_write(params: RedisWriteInput | dict[str, Any]) -> ConnectorResult:
    """Save a string (`value`) or hash (`mapping`) in Valkey or DragonflyDB.

    Suits watermarks and other small state shared between jobs.
    """
    return write_key(params, ValkeyConnection.from_env())


@connector_tool("valkey_read", RedisReadInput)
def valkey_read(params: RedisReadInput | dict[str, Any]) -> ConnectorResult:
    """Read a string or hash from Valkey or DragonflyDB into `metadata.value`.

    A missing key is not an error: it returns `row_count` 0 and a null value.
    """
    return read_key(params, ValkeyConnection.from_env())
