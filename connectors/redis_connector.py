"""Redis connector: agent state, run metadata and benchmark metrics."""

from __future__ import annotations

import functools
import json
import time
from datetime import UTC, datetime
from typing import Any

import redis
from pydantic import Field, model_validator
from redis.backoff import ExponentialBackoff
from redis.retry import Retry

from connectors.base import ConnectorResult, ToolInput, connector_tool, success
from connectors.connections import RedisConnection

_RUN_INDEX = "bench:index"


class RedisWriteInput(ToolInput):
    """Write a string or a hash. Provide exactly one of ``value`` or ``mapping``."""

    key: str = Field(min_length=1, description="Key name. The configured prefix is added.")
    value: str | None = Field(
        None, description="String to store. Replaces whatever the key held before."
    )
    mapping: dict[str, Any] | None = Field(
        None,
        min_length=1,
        description="Hash fields to set. Other fields of an existing hash are kept.",
    )
    ttl_seconds: int | None = Field(None, ge=1, description="Expire the key after this long.")

    @model_validator(mode="after")
    def _one_value(self) -> RedisWriteInput:
        if (self.value is None) == (self.mapping is None):
            raise ValueError("provide exactly one of 'value' or 'mapping'")
        return self


class RedisReadInput(ToolInput):
    """Read a string or a hash."""

    key: str = Field(min_length=1, description="Key name. The configured prefix is added.")


class BenchmarkLogInput(ToolInput):
    """Record one benchmark run."""

    run_id: str = Field(min_length=1, description="Unique run name. Reusing one updates that run.")
    metrics: dict[str, Any] = Field(
        min_length=1,
        description='Metrics and labels, e.g. {"engine": "duckdb", "execution_time_sec": 1.2}.',
    )


class BenchmarkListInput(ToolInput):
    """List recent benchmark runs."""

    limit: int = Field(20, ge=1, le=500, description="Maximum number of runs to return.")


@functools.lru_cache(maxsize=4)
def _client_for(settings: RedisConnection) -> redis.Redis:
    """One pooled, thread-safe client per distinct configuration."""
    password = settings.password.get_secret_value() if settings.password else None
    return redis.Redis(
        host=settings.host,
        port=settings.port,
        db=settings.db,
        username=settings.username,
        password=password,
        ssl=settings.ssl,
        socket_timeout=settings.timeout,
        socket_connect_timeout=settings.timeout,
        max_connections=settings.max_connections,
        decode_responses=True,
        retry=Retry(ExponentialBackoff(), 1),  # Report an unreachable server quickly.
    )


def _connect(settings: RedisConnection | None = None) -> tuple[redis.Redis, str]:
    settings = settings or RedisConnection.from_env()
    return _client_for(settings), settings.key_prefix


def _encode(mapping: dict[str, Any]) -> dict[str, str]:
    """Keep strings as they are and store everything else as JSON."""
    return {
        field: value if isinstance(value, str) else json.dumps(value, default=str)
        for field, value in mapping.items()
    }


def ping(settings: RedisConnection | None = None) -> ConnectorResult:
    """Shared with the Valkey connector, as are ``write_key`` and ``read_key``."""
    client, prefix = _connect(settings)
    start = time.perf_counter()
    client.ping()
    return success(latency_ms=round((time.perf_counter() - start) * 1000, 3), key_prefix=prefix)


def write_key(params: RedisWriteInput, settings: RedisConnection | None = None) -> ConnectorResult:
    client, prefix = _connect(settings)
    key = prefix + params.key
    if params.mapping is None:
        client.set(key, params.value, ex=params.ttl_seconds)
        return success(row_count=1, key=params.key, type="string")

    with client.pipeline(transaction=True) as pipe:
        pipe.hset(key, mapping=_encode(params.mapping))
        if params.ttl_seconds:
            pipe.expire(key, params.ttl_seconds)
        pipe.execute()
    return success(row_count=len(params.mapping), key=params.key, type="hash")


def read_key(params: RedisReadInput, settings: RedisConnection | None = None) -> ConnectorResult:
    client, prefix = _connect(settings)
    key = prefix + params.key
    kind = client.type(key)
    if kind == "none":
        value, count = None, 0
    elif kind == "string":
        value = client.get(key)
        count = int(value is not None)
    elif kind == "hash":
        value = client.hgetall(key)
        count = len(value)
    else:
        raise TypeError(f"key {params.key!r} is a {kind}; only strings and hashes are supported")
    return success(row_count=count, key=params.key, type=kind, value=value)


@connector_tool("redis_health_check")
def health_check() -> ConnectorResult:
    """Check that Redis is reachable and accepts the configured credentials."""
    return ping()


@connector_tool("redis_write", RedisWriteInput)
def redis_write(params: RedisWriteInput | dict[str, Any]) -> ConnectorResult:
    """Save state in Redis as a string (`value`) or a hash (`mapping`).

    Use a hash for records whose fields change independently. Hash values that are not
    strings are stored as JSON. `row_count` is the number of values written.
    """
    return write_key(params)


@connector_tool("redis_read", RedisReadInput)
def redis_read(params: RedisReadInput | dict[str, Any]) -> ConnectorResult:
    """Read a string or hash from Redis into `metadata.value`.

    A missing key is not an error: it returns `row_count` 0 and a null value. Values come
    back as strings, as stored.
    """
    return read_key(params)


@connector_tool("redis_log_benchmark", BenchmarkLogInput)
def log_benchmark(params: BenchmarkLogInput | dict[str, Any]) -> ConnectorResult:
    """Record the metrics of a benchmark run, with the time it was logged.

    Use redis_list_benchmarks to read the runs back.
    """
    client, prefix = _connect()
    now = datetime.now(UTC)
    record = {**params.metrics, "logged_at": now.isoformat()}
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(f"{prefix}bench:run:{params.run_id}", mapping=_encode(record))
        pipe.zadd(prefix + _RUN_INDEX, {params.run_id: now.timestamp()})
        pipe.execute()
    return success(row_count=1, run_id=params.run_id)


@connector_tool("redis_list_benchmarks", BenchmarkListInput)
def list_benchmarks(params: BenchmarkListInput | dict[str, Any]) -> ConnectorResult:
    """Return the most recently logged benchmark runs, newest first, in `metadata.runs`."""
    client, prefix = _connect()
    run_ids = client.zrevrange(prefix + _RUN_INDEX, 0, params.limit - 1)
    with client.pipeline(transaction=False) as pipe:
        for run_id in run_ids:
            pipe.hgetall(f"{prefix}bench:run:{run_id}")
        records = pipe.execute()
    runs = [{"run_id": run_id, **record} for run_id, record in zip(run_ids, records, strict=True)]
    return success(row_count=len(runs), runs=runs)
