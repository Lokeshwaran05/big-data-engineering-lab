"""Load the same five sample customers into every database that can be reached.

Everything is stored under names starting with "sample", and loading again replaces only that.
Run it with ``python -m samples.databases``, or use notebooks/sample_databases.ipynb.
"""

from __future__ import annotations

import datetime
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING

from connectors import (
    cassandra_connector,
    clickhouse_connector,
    duckdb_connector,
    ignite_connector,
    memcached_connector,
    milvus_connector,
    mongodb_connector,
    mysql_connector,
    neo4j_connector,
    opensearch_connector,
    pgvector_connector,
    postgres_connector,
    qdrant_connector,
    redis_connector,
    trino_connector,
    valkey_connector,
)
from connectors.base import ConnectorResult, success
from connectors.connections import CassandraConnection, IgniteConnection
from connectors.spark import (
    PACKAGES,
    add_packages,
    get_spark,
    json_safe,
    require_package,
    rows_to_df,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

TABLE = "sample_customers"
VECTORS = "sample_vectors"

CUSTOMERS = [
    {"id": 1, "name": "Asha", "city": "Chennai", "amount": "120.50", "signup": "2024-01-05"},
    {"id": 2, "name": "Ben", "city": "London", "amount": "75.00", "signup": "2024-02-11"},
    {"id": 3, "name": "Chen", "city": "Singapore", "amount": "310.25", "signup": "2024-03-19"},
    {"id": 4, "name": "Divya", "city": "Bengaluru", "amount": "42.10", "signup": "2024-04-23"},
    {"id": 5, "name": "Elena", "city": "Madrid", "amount": "99.99", "signup": "2024-05-30"},
]


def customers(spark: SparkSession) -> DataFrame:
    """The sample customers as a DataFrame."""
    rows = [
        {
            **row,
            "amount": Decimal(row["amount"]),
            "signup": datetime.date.fromisoformat(row["signup"]),
        }
        for row in CUSTOMERS
    ]
    return rows_to_df(spark, rows).selectExpr(
        "CAST(id AS INT) AS id",
        "name",
        "city",
        "CAST(amount AS DECIMAL(10, 2)) AS amount",
        "signup",
    )


def _vectors(df: DataFrame) -> DataFrame:
    """Made-up three-number vectors. Real ones come from an embedding model."""
    return df.selectExpr(
        "id", "name", "city", "array(cos(id / 5D), sin(id / 5D), CAST(0 AS DOUBLE)) AS embedding"
    )


# --- Loaders that need more than one call --------------------------------------------------


def _load_duckdb(df: DataFrame) -> ConnectorResult:
    values = ", ".join(
        f"({c['id']}, '{c['name']}', '{c['city']}', {c['amount']}, '{c['signup']}')"
        for c in CUSTOMERS
    )
    return duckdb_connector.duckdb_execute(
        {
            "sql": f"CREATE OR REPLACE TABLE {TABLE} "
            "(id INTEGER, name VARCHAR, city VARCHAR, amount DECIMAL(10, 2), signup DATE); "
            f"INSERT INTO {TABLE} VALUES {values}"
        }
    )


def _load_hashes(write: Callable[..., ConnectorResult]) -> ConnectorResult:
    for row in CUSTOMERS:
        result = write({"key": f"sample:customer:{row['id']}", "mapping": json_safe(row)})
        if not result.ok:
            return result
    return success(row_count=len(CUSTOMERS))


def _load_cassandra(df: DataFrame) -> ConnectorResult:
    with cassandra_connector._session(use_keyspace=False) as session:
        keyspace = CassandraConnection.from_env().keyspace
        session.execute(
            f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
        )
        session.execute(
            f"CREATE TABLE IF NOT EXISTS {keyspace}.{TABLE} "
            "(id int PRIMARY KEY, name text, city text, amount decimal, signup date)"
        )
    return cassandra_connector.cassandra_write({"table": TABLE}, df=df)


def _load_ignite(df: DataFrame) -> ConnectorResult:
    spark = df.sparkSession
    require_package(spark, "ignite")
    options = IgniteConnection.from_env().jdbc_options()
    properties = spark._jvm.java.util.Properties()
    for name in ("user", "password"):
        if name in options:
            properties.setProperty(name, options[name])
    loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass(options["driver"]).newInstance()
    connection = driver.connect(options["url"], properties)
    try:
        statement = connection.createStatement()
        statement.execute(f"DROP TABLE IF EXISTS {TABLE}")
        statement.execute(
            f"CREATE TABLE {TABLE} (id INT PRIMARY KEY, name VARCHAR, city VARCHAR, "
            "amount DECIMAL(10, 2), signup DATE)"
        )
    finally:
        connection.close()
    return ignite_connector.ignite_write({"table": TABLE}, df=df)


# --- All databases -------------------------------------------------------------------------


@dataclass(frozen=True)
class Database:
    health_check: Callable[[], ConnectorResult]
    load: Callable[[DataFrame], ConnectorResult]


_OVERWRITE = {"table": TABLE, "mode": "overwrite"}

DATABASES = {
    "postgres": Database(
        postgres_connector.health_check,
        lambda df: postgres_connector.postgres_write(_OVERWRITE, df=df),
    ),
    "mysql": Database(
        mysql_connector.health_check, lambda df: mysql_connector.mysql_write(_OVERWRITE, df=df)
    ),
    "clickhouse": Database(
        clickhouse_connector.health_check,
        lambda df: clickhouse_connector.clickhouse_write({**_OVERWRITE, "order_by": ["id"]}, df=df),
    ),
    "duckdb": Database(
        # Its health check fails until the file exists, and this creates it.
        lambda: duckdb_connector.duckdb_execute({"sql": "SELECT 1"}),
        _load_duckdb,
    ),
    "trino": Database(
        trino_connector.health_check,
        lambda df: success(note="Nothing to load: Trino has built-in tables such as tpch.tiny"),
    ),
    "ignite": Database(ignite_connector.health_check, _load_ignite),
    "redis": Database(
        redis_connector.health_check, lambda df: _load_hashes(redis_connector.redis_write)
    ),
    "valkey": Database(
        valkey_connector.health_check, lambda df: _load_hashes(valkey_connector.valkey_write)
    ),
    "memcached": Database(
        memcached_connector.health_check,
        lambda df: memcached_connector.memcached_write(
            {"key_column": "key"},
            df=df.selectExpr("concat('sample_customer_', id) AS key", "*"),
        ),
    ),
    "mongodb": Database(
        mongodb_connector.health_check,
        lambda df: mongodb_connector.mongodb_write(
            {"collection": TABLE, "mode": "overwrite"}, df=df.withColumnRenamed("id", "_id")
        ),
    ),
    "cassandra": Database(cassandra_connector.health_check, _load_cassandra),
    "neo4j": Database(
        neo4j_connector.health_check,
        lambda df: neo4j_connector.neo4j_write(
            {"label": "SampleCustomer", "key_column": "id"},
            df=df.withColumn("amount", df["amount"].cast("double")),  # Neo4j has no decimals.
        ),
    ),
    "opensearch": Database(
        opensearch_connector.health_check,
        lambda df: opensearch_connector.opensearch_write(
            {"index": TABLE, "id_column": "id"}, df=df
        ),
    ),
    "qdrant": Database(
        qdrant_connector.health_check,
        lambda df: qdrant_connector.qdrant_write({"collection": VECTORS}, df=_vectors(df)),
    ),
    "milvus": Database(
        milvus_connector.health_check,
        lambda df: milvus_connector.milvus_write({"collection": VECTORS}, df=_vectors(df)),
    ),
    "pgvector": Database(
        pgvector_connector.health_check,
        lambda df: pgvector_connector.pgvector_write({"collection": VECTORS}, df=_vectors(df)),
    ),
}


def _reason(error: str) -> str:
    """Shorten the two usual causes, which every client words differently."""
    text = error.lower()
    if any(sign in text for sign in ("refused", "10061", "fail connecting")):
        return "not running"
    if any(sign in text for sign in ("password", "unauthorized", "authentication", "noauth")):
        return "check the user and password in .env"
    return error.strip().splitlines()[0][:110]


def find_databases() -> list[str]:
    """Print the status of every database, and return the names of those that are ready."""
    with ThreadPoolExecutor(len(DATABASES)) as pool:
        checks = {name: pool.submit(db.health_check) for name, db in DATABASES.items()}
        results = {name: check.result() for name, check in checks.items()}
    for name, result in results.items():
        reason = "" if result.ok else _reason(result.metadata["error"])
        print(f"{name:<11} {'ready' if result.ok else 'skipped':<8} {reason}".rstrip())
    return [name for name, result in results.items() if result.ok]


def start_spark(names: list[str]) -> SparkSession:
    """Start Spark with the packages these databases need."""
    needed = [name for name in names if name in PACKAGES]
    if needed:
        add_packages(*needed)
    return get_spark()


def load_samples(names: list[str], spark: SparkSession) -> dict[str, ConnectorResult]:
    """Write the sample customers to the named databases and print the outcome."""
    df = customers(spark).cache()
    results = {}
    for name in names:
        results[name] = result = DATABASES[name].load(df)
        detail = result.metadata.get("note") or f"{result.row_count} records"
        print(f"{name:<11} {detail if result.ok else 'FAILED: ' + result.metadata['error']}")
    df.unpersist()
    return results


if __name__ == "__main__":
    ready = find_databases()
    session = start_spark(ready)
    outcome = load_samples(ready, session)
    session.stop()
    raise SystemExit(0 if all(result.ok for result in outcome.values()) else 1)
