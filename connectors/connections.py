"""Every external connection used by the connectors, defined in one place.

This file describes *which* settings exist; it never contains their values.
Values are read from environment variables, which come from:

* a git-ignored ``.env`` file on a developer machine (see ``.env.example``);
* GitHub Actions Secrets in CI (see ``.github/workflows/ci.yml``);
* a secret manager that injects environment variables in production.

Variables that are already set always win over ``.env``.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from dotenv import find_dotenv, load_dotenv
from pydantic import BaseModel, ConfigDict, Field, SecretStr

_SECRET_VARIABLES = ("POSTGRES_PASSWORD", "REDIS_PASSWORD")


class _Connection(BaseModel):
    """Immutable settings loaded from ``<PREFIX>_<FIELD>`` variables."""

    model_config = ConfigDict(frozen=True)

    @classmethod
    def _load(cls, prefix: str):
        load_dotenv(find_dotenv(usecwd=True), override=False)
        values = {}
        for name in cls.model_fields:
            value = os.environ.get(f"{prefix}_{name.upper()}")
            if value:  # An empty variable means "not configured".
                values[name] = value
        return cls(**values)


class PostgresConnection(_Connection):
    """PostgreSQL settings (``POSTGRES_*``)."""

    host: str = "localhost"
    port: int = Field(5432, ge=1, le=65535)
    database: str = "postgres"
    user: str = "postgres"
    password: SecretStr = SecretStr("")
    sslmode: Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"] = "prefer"
    connect_timeout: int = Field(10, ge=1)

    @classmethod
    def from_env(cls) -> PostgresConnection:
        return cls._load("POSTGRES")

    @property
    def jdbc_url(self) -> str:
        """JDBC URL without credentials, so it is safe to log."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    def jdbc_options(self) -> dict[str, str]:
        """Options for ``spark.read/write.format("jdbc")``. Contains the password."""
        return {
            "url": self.jdbc_url,
            "driver": "org.postgresql.Driver",
            "user": self.user,
            "password": self.password.get_secret_value(),
            "sslmode": self.sslmode,
            "connectTimeout": str(self.connect_timeout),
            "ApplicationName": "lakehouse-agent-bench",
        }

    def psycopg_kwargs(self) -> dict[str, str | int]:
        """Arguments for ``psycopg.connect``. Contains the password."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password.get_secret_value(),
            "sslmode": self.sslmode,
            "connect_timeout": self.connect_timeout,
            "application_name": "lakehouse-agent-bench",
        }


class DuckDBConnection(_Connection):
    """DuckDB settings (``DUCKDB_*``)."""

    path: Path = Path("data/bench.duckdb")
    staging_dir: Path = Path("data/staging")
    allow_external_access: bool = False

    @classmethod
    def from_env(cls) -> DuckDBConnection:
        return cls._load("DUCKDB")


class RedisConnection(_Connection):
    """Redis settings (``REDIS_*``)."""

    host: str = "localhost"
    port: int = Field(6379, ge=1, le=65535)
    db: int = Field(0, ge=0)
    username: str | None = None
    password: SecretStr | None = None
    ssl: bool = False
    key_prefix: str = "lakebench:"
    timeout: float = Field(5.0, gt=0)
    max_connections: int = Field(20, ge=1)

    @classmethod
    def from_env(cls) -> RedisConnection:
        return cls._load("REDIS")


class SparkSettings(_Connection):
    """Where Spark sessions come from (``SPARK_*``)."""

    workspace_dir: Path | None = None
    master: str = "local[*]"

    @classmethod
    def from_env(cls) -> SparkSettings:
        return cls._load("SPARK")


def redact(text: str) -> str:
    """Remove configured secret values from text that may be logged or sent to an LLM."""
    for name in _SECRET_VARIABLES:
        secret = os.environ.get(name)
        if secret:
            text = text.replace(secret, "***")
    return text
