"""Every external connection used by the connectors, defined in one place.

This file describes *which* settings exist; it never contains their values.
Values are read from environment variables, which come from:

* a git-ignored ``.env`` file on a developer machine (see ``.env.example``);
* optionally a credentials file shared by several projects, named by ``SECRETS_ENV_FILE``;
* GitHub Actions Secrets in CI (see ``.github/workflows/ci.yml``);
* a secret manager that injects environment variables in production.

Variables that are already set win over ``.env``, which wins over the shared file. Each class reads
``<PREFIX>_<FIELD>``, so ``MySQLConnection.password`` comes from ``MYSQL_PASSWORD``.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import ClassVar, Literal, Self
from urllib.parse import quote_plus

from dotenv import dotenv_values, find_dotenv, load_dotenv
from pydantic import BaseModel, ConfigDict, Field, SecretStr

_NO_PASSWORD = SecretStr("")


def _port(default: int):
    return Field(default, ge=1, le=65535)


def _lookup(names: list[str]) -> dict[str, str]:
    """Find settings in the environment, then ``.env``, then the shared credentials file.

    The shared file is not copied into the environment: it may hold keys of other projects,
    which Spark and other child processes would inherit. Empty means "not configured".
    """
    load_dotenv(find_dotenv(usecwd=True), override=False)
    shared = {}
    if location := os.environ.get("SECRETS_ENV_FILE"):
        path = Path(location).expanduser()
        if not path.is_file():
            raise FileNotFoundError(f"SECRETS_ENV_FILE does not exist: {path}")
        shared = dotenv_values(path, interpolate=False)
    found = {name: os.environ.get(name) or shared.get(name) for name in names}
    return {name: value for name, value in found.items() if value}


class _Connection(BaseModel):
    """Immutable settings loaded from the environment."""

    model_config = ConfigDict(frozen=True)
    prefix: ClassVar[str]

    @classmethod
    def from_env(cls) -> Self:
        fields = {f"{cls.prefix}_{name.upper()}": name for name in cls.model_fields}
        return cls(**{fields[name]: value for name, value in _lookup(list(fields)).items()})

    def secret(self, field: str = "password") -> str:
        """Return a secret in plain text. Never log the result."""
        return getattr(self, field).get_secret_value()


# --- SQL ---------------------------------------------------------------------------------


class PostgresConnection(_Connection):
    """PostgreSQL, including pgvector."""

    prefix = "POSTGRES"

    host: str = "localhost"
    port: int = _port(5432)
    database: str = "postgres"
    user: str = "postgres"
    password: SecretStr = _NO_PASSWORD
    sslmode: Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"] = "prefer"
    connect_timeout: int = Field(10, ge=1)

    @property
    def jdbc_url(self) -> str:
        """JDBC URL without credentials, so it is safe to log."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    def jdbc_options(self) -> dict[str, str]:
        """Options for Spark's JDBC source. Contains the password."""
        return {
            "url": self.jdbc_url,
            "driver": "org.postgresql.Driver",
            "user": self.user,
            "password": self.secret(),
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
            "password": self.secret(),
            "sslmode": self.sslmode,
            "connect_timeout": self.connect_timeout,
            "application_name": "lakehouse-agent-bench",
        }


class MySQLConnection(_Connection):
    """MySQL or MariaDB."""

    prefix = "MYSQL"

    host: str = "localhost"
    port: int = _port(3306)
    database: str = "bench"
    user: str = "root"
    password: SecretStr = _NO_PASSWORD
    sslmode: Literal["DISABLED", "PREFERRED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"] = (
        "PREFERRED"
    )

    def jdbc_options(self) -> dict[str, str]:
        return {
            "url": f"jdbc:mysql://{self.host}:{self.port}/{self.database}",
            "driver": "com.mysql.cj.jdbc.Driver",
            "user": self.user,
            "password": self.secret(),
            "sslMode": self.sslmode,
            "useCursorFetch": "true",  # Without this the driver loads whole results into memory.
            "rewriteBatchedStatements": "true",
        }


class ClickHouseConnection(_Connection):
    """ClickHouse over its HTTP port."""

    prefix = "CLICKHOUSE"

    host: str = "localhost"
    port: int = _port(8123)
    database: str = "default"
    user: str = "default"
    password: SecretStr = _NO_PASSWORD
    ssl: bool = False

    @property
    def http_url(self) -> str:
        return f"{'https' if self.ssl else 'http'}://{self.host}:{self.port}"

    def jdbc_options(self) -> dict[str, str]:
        return {
            "url": f"jdbc:clickhouse:{self.http_url}/{self.database}",
            "driver": "com.clickhouse.jdbc.ClickHouseDriver",
            "user": self.user,
            "password": self.secret(),
        }


class TrinoConnection(_Connection):
    """Trino. A password requires ``TRINO_SSL=true``."""

    prefix = "TRINO"

    host: str = "localhost"
    port: int = _port(8080)
    catalog: str = "tpch"
    user: str = "bench"
    password: SecretStr = _NO_PASSWORD
    ssl: bool = False

    @property
    def http_url(self) -> str:
        return f"{'https' if self.ssl else 'http'}://{self.host}:{self.port}"

    def jdbc_options(self) -> dict[str, str]:
        options = {
            "url": f"jdbc:trino://{self.host}:{self.port}/{self.catalog}",
            "driver": "io.trino.jdbc.TrinoDriver",
            "user": self.user,
            "SSL": str(self.ssl).lower(),
        }
        if self.secret():
            options["password"] = self.secret()
        return options


class IgniteConnection(_Connection):
    """Apache Ignite 2.x thin client port."""

    prefix = "IGNITE"

    host: str = "localhost"
    port: int = _port(10800)
    user: str = ""
    password: SecretStr = _NO_PASSWORD

    def jdbc_options(self) -> dict[str, str]:
        options = {
            "url": f"jdbc:ignite:thin://{self.host}:{self.port}",
            "driver": "org.apache.ignite.IgniteJdbcThinDriver",
        }
        if self.user:
            options |= {"user": self.user, "password": self.secret()}
        return options


class DuckDBConnection(_Connection):
    """DuckDB file."""

    prefix = "DUCKDB"

    path: Path = Path("data/bench.duckdb")
    staging_dir: Path = Path("data/staging")
    allow_external_access: bool = False


# --- Caches ------------------------------------------------------------------------------


class RedisConnection(_Connection):
    """Redis."""

    prefix = "REDIS"

    host: str = "localhost"
    port: int = _port(6379)
    db: int = Field(0, ge=0)
    username: str | None = None
    password: SecretStr | None = None
    ssl: bool = False
    key_prefix: str = "lakebench:"
    timeout: float = Field(5.0, gt=0)
    max_connections: int = Field(20, ge=1)


class ValkeyConnection(RedisConnection):
    """Valkey or DragonflyDB."""

    prefix = "VALKEY"

    port: int = _port(6380)


class MemcachedConnection(_Connection):
    """Memcached. It has no authentication, so keep it on a private network."""

    prefix = "MEMCACHED"

    host: str = "localhost"
    port: int = _port(11211)
    key_prefix: str = "lakebench:"
    timeout: float = Field(5.0, gt=0)


# --- NoSQL, search and vectors -----------------------------------------------------------


class MongoDBConnection(_Connection):
    """MongoDB. Keep credentials out of ``MONGODB_URI``; set the user and password instead."""

    prefix = "MONGODB"

    uri: str = "mongodb://localhost:27017/"
    database: str = "bench"
    user: str = ""
    password: SecretStr = _NO_PASSWORD

    def full_uri(self) -> str:
        """The URI including credentials. Never log it."""
        if not self.user:
            return self.uri
        scheme, rest = self.uri.split("://", 1)
        return f"{scheme}://{quote_plus(self.user)}:{quote_plus(self.secret())}@{rest}"


class CassandraConnection(_Connection):
    """Apache Cassandra or ScyllaDB. ``CASSANDRA_HOST`` may be a comma-separated list."""

    prefix = "CASSANDRA"

    host: str = "localhost"
    port: int = _port(9042)
    keyspace: str = "bench"
    user: str = ""
    password: SecretStr = _NO_PASSWORD


class Neo4jConnection(_Connection):
    """Neo4j."""

    prefix = "NEO4J"

    uri: str = "bolt://localhost:7687"
    database: str = "neo4j"
    user: str = "neo4j"
    password: SecretStr = _NO_PASSWORD


class OpenSearchConnection(_Connection):
    """OpenSearch or Elasticsearch."""

    prefix = "OPENSEARCH"

    url: str = "http://localhost:9200"
    user: str = ""
    password: SecretStr = _NO_PASSWORD
    verify_certs: bool = True


class QdrantConnection(_Connection):
    """Qdrant."""

    prefix = "QDRANT"

    url: str = "http://localhost:6333"
    api_key: SecretStr = _NO_PASSWORD


class MilvusConnection(_Connection):
    """Milvus."""

    prefix = "MILVUS"

    uri: str = "http://localhost:19530"
    token: SecretStr = _NO_PASSWORD


# --- Files and object storage ------------------------------------------------------------


class FilesConnection(_Connection):
    """Local files. Tools can only reach paths inside ``FILES_BASE_DIR``."""

    prefix = "FILES"

    base_dir: Path = Path("data/files")

    def resolve(self, path: str) -> Path:
        base = self.base_dir.resolve()
        target = (base / path).resolve()
        if target != base and base not in target.parents:
            raise PermissionError(f"{path!r} is outside FILES_BASE_DIR")
        return target


class S3Connection(_Connection):
    """Any S3-compatible store: MinIO, SeaweedFS, Apache Ozone's S3 gateway, or AWS."""

    prefix = "S3"

    endpoint: str = "http://localhost:9000"
    region: str = "us-east-1"
    access_key: SecretStr = _NO_PASSWORD
    secret_key: SecretStr = _NO_PASSWORD


# --- Streaming ---------------------------------------------------------------------------


class KafkaConnection(_Connection):
    """Kafka or Redpanda, also used to read Debezium topics."""

    prefix = "KAFKA"

    bootstrap_servers: str = "localhost:9092"
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] = "PLAIN"
    user: str = ""
    password: SecretStr = _NO_PASSWORD

    def spark_options(self) -> dict[str, str]:
        options = {
            "kafka.bootstrap.servers": self.bootstrap_servers,
            "kafka.security.protocol": self.security_protocol,
        }
        if self.security_protocol.startswith("SASL"):
            module = "plain.Plain" if self.sasl_mechanism == "PLAIN" else "scram.Scram"
            user, password = (
                value.replace("\\", "\\\\").replace('"', '\\"')
                for value in (self.user, self.secret())
            )
            options["kafka.sasl.mechanism"] = self.sasl_mechanism
            options["kafka.sasl.jaas.config"] = (
                f"org.apache.kafka.common.security.{module}LoginModule required "
                f'username="{user}" password="{password}";'
            )
        return options

    def client_config(self) -> dict[str, str]:
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
        }
        if self.security_protocol.startswith("SASL"):
            config |= {
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.user,
                "sasl.password": self.secret(),
            }
        return config


class PulsarConnection(_Connection):
    """Apache Pulsar."""

    prefix = "PULSAR"

    service_url: str = "pulsar://localhost:6650"
    admin_url: str = "http://localhost:8080"
    token: SecretStr = _NO_PASSWORD


class MqttConnection(_Connection):
    """Mosquitto or any other MQTT broker."""

    prefix = "MQTT"

    host: str = "localhost"
    port: int = _port(1883)
    user: str = ""
    password: SecretStr = _NO_PASSWORD
    tls: bool = False


# --- APIs --------------------------------------------------------------------------------


class RestConnection(_Connection):
    """A REST API, also used by dlt. Tools can only call paths below ``REST_BASE_URL``."""

    prefix = "REST"

    base_url: str = "http://localhost:8000"
    token: SecretStr = _NO_PASSWORD
    timeout: float = Field(30.0, gt=0)
    # The most the provider allows. 0 requests per second means no limit.
    parallel_requests: int = Field(8, ge=1, le=64)
    requests_per_second: float = Field(0, ge=0)


class GraphQLConnection(_Connection):
    """A GraphQL endpoint such as Strawberry or Hasura."""

    prefix = "GRAPHQL"

    url: str = "http://localhost:8000/graphql"
    token: SecretStr = _NO_PASSWORD
    timeout: float = Field(30.0, gt=0)


class FlightConnection(_Connection):
    """An Arrow Flight (gRPC) server."""

    prefix = "FLIGHT"

    uri: str = "grpc://localhost:8815"
    token: SecretStr = _NO_PASSWORD


class DltConnection(_Connection):
    """Where dlt keeps pipeline state and loaded files."""

    prefix = "DLT"

    data_dir: Path = Path("data/dlt")


class MeltanoConnection(_Connection):
    """An existing Meltano project. Meltano keeps the credentials of its own taps."""

    prefix = "MELTANO"

    project_dir: Path = Path("meltano")
    executable: str = "meltano"
    timeout: int = Field(600, ge=1)


# --- Spark -------------------------------------------------------------------------------


class SparkSettings(_Connection):
    """Where Spark sessions come from, and which connector packages they load."""

    prefix = "SPARK"

    workspace_dir: Path | None = None
    master: str = "local[*]"
    connectors: str = "postgres"


def _connection_classes(parent: type[_Connection] = _Connection) -> list[type[_Connection]]:
    found = []
    for child in parent.__subclasses__():
        found += [child, *_connection_classes(child)]
    return found


def redact(text: str) -> str:
    """Remove configured secret values from text that may be logged or sent to an LLM."""
    names = [
        f"{connection.prefix}_{name.upper()}"
        for connection in _connection_classes()
        for name, field in connection.model_fields.items()
        if "SecretStr" in str(field.annotation)
    ]
    try:
        secrets = _lookup(names).values()
    except OSError:  # The shared file is unreadable, so nothing was loaded from it.
        secrets = [value for name in names if (value := os.environ.get(name))]
    for secret in secrets:
        text = text.replace(secret, "***").replace(quote_plus(secret), "***")
    return text
