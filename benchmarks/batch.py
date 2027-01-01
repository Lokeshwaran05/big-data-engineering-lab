"""Batch tests: Parquet files with Spark, and PostgreSQL through its connector."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import TYPE_CHECKING

from benchmarks.results import Results
from connectors import postgres_connector
from connectors.base import ConnectorResult
from connectors.connections import PostgresConnection
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

CUSTOMERS = 100_000
TABLE = "sample_benchmark"


def orders(spark: SparkSession, records: int) -> DataFrame:
    """Made-up orders of about 45 bytes each in Parquet. The same size gives the same rows."""
    return spark.range(1, records + 1).selectExpr(
        "id",
        f"CAST(id % {CUSTOMERS} AS INT) AS customer",
        "CAST(rand(7) * 1000 AS DECIMAL(10, 2)) AS amount",
        "date_add(DATE '2024-01-01', CAST(id % 365 AS INT)) AS day",
        "md5(CAST(id AS STRING)) AS ref",
    )


def run_all(df: DataFrame) -> None:
    """Compute every row and throw the result away."""
    df.write.format("noop").mode("overwrite").save()


def check(result: ConnectorResult) -> ConnectorResult:
    if not result.ok:
        raise RuntimeError(result.metadata["error"])
    return result


def files(results: Results, sizes: list[int], folder: Path) -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    cores = spark.sparkContext.defaultParallelism
    customers = spark.range(CUSTOMERS).selectExpr("id AS customer", "id % 20 AS region")
    run_all(orders(spark, 100_000).groupBy("customer").count())  # Starting up is not measured.

    for records in sizes:
        path = folder / f"orders-{records}"
        about = {"parallel": cores}
        try:

            def write(path: Path = path, records: int = records) -> None:
                orders(spark, records).write.mode("overwrite").parquet(path.as_posix())

            results.measure("batch", "write Parquet", records, write, **about)
            about["size"] = sum(file.stat().st_size for file in path.glob("*.parquet"))
            table = spark.read.parquet(path.as_posix())
            tests = {
                "group Parquet": table.groupBy("day").agg({"amount": "sum", "ref": "max"}),
                # The hint stops Spark from sending the small table to every worker, so that this
                # measures a join that moves both tables.
                "join Parquet": table.join(customers.hint("merge"), "customer")
                .groupBy("region")
                .agg({"amount": "sum", "ref": "max"}),
                "sort Parquet": table.orderBy("ref"),
            }
            for name, df in tests.items():
                results.measure("batch", name, records, lambda df=df: run_all(df), **about)
        finally:
            shutil.rmtree(path, ignore_errors=True)


def postgres(results: Results, sizes: list[int]) -> None:
    import psycopg

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    run_all(orders(spark, 100_000))
    with psycopg.connect(**PostgresConnection.from_env().psycopg_kwargs(), autocommit=True) as db:
        if db.execute("SELECT to_regclass(%s)", [TABLE]).fetchone()[0]:
            raise RuntimeError(f"Table {TABLE} already exists; drop it if you do not need it")
        try:
            for records in sizes:
                for connections in (1, 4, 8):
                    df = orders(spark, records).repartition(connections)
                    request = {
                        "table": TABLE,
                        "mode": "overwrite",
                        "num_partitions": connections,
                    }

                    def write(df: DataFrame = df, request: dict = request) -> float:
                        result = check(postgres_connector.postgres_write(request, df=df))
                        return result.metadata["write_time_sec"]

                    results.measure(
                        "batch", "write PostgreSQL", records, write, parallel=connections
                    )

                db.execute(f"ALTER TABLE {TABLE} ADD PRIMARY KEY (id)")
                db.execute(f"VACUUM ANALYZE {TABLE}")
                for connections in (1, 4, 8):
                    request = {"table": TABLE, "count_rows": False}
                    if connections > 1:
                        request |= {
                            "partition_column": "id",
                            "lower_bound": 1,
                            "upper_bound": records,
                            "num_partitions": connections,
                        }

                    def read(request: dict = request) -> None:
                        run_all(check(postgres_connector.postgres_read(request)).spark_df)

                    results.measure("batch", "read PostgreSQL", records, read, parallel=connections)
                db.execute(f"DROP TABLE {TABLE}")
        finally:
            db.execute(f"DROP TABLE IF EXISTS {TABLE}")
