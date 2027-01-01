"""Batch tests: Parquet files with Spark, and PostgreSQL through its connector."""

from __future__ import annotations

import re
import shutil
import tempfile
import time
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
# Disk space per record: the Parquet files, and the scratch files of each query.
BYTES = {"write": 50, "group": 5, "join": 100, "sort": 130}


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


def clean_up(spark: SparkSession) -> None:
    """Delete the scratch files of earlier queries, which Spark keeps until Java frees memory."""
    spark.sparkContext._jvm.System.gc()
    time.sleep(2)


def check_space(records: int, tests: tuple[str, ...], folder: Path) -> None:
    """Stop before a test that could fill the disk."""
    needed = records * sum(BYTES[test] for test in ("write", max(tests, key=BYTES.get)))
    for place in (folder, Path(tempfile.gettempdir())):
        free = shutil.disk_usage(place).free
        if needed > free * 0.9:
            raise RuntimeError(
                f"{records:,} records need about {needed / 1e9:,.0f} GB, but {place} has only "
                f"{free / 1e9:,.0f} GB free. Use fewer records, or --only group."
            )


def files(
    results: Results,
    sizes: list[int],
    folder: Path,
    only: tuple[str, ...] = ("group", "join", "sort"),
) -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    cores = spark.sparkContext.defaultParallelism
    cluster = re.match(r"local-cluster\[(\d+)", spark.sparkContext.master)
    workers = f", {cluster[1]} workers" if cluster else ""
    customers = spark.range(CUSTOMERS).selectExpr("id AS customer", "id % 20 AS region")
    run_all(orders(spark, 100_000).groupBy("customer").count())  # Starting up is not measured.

    for records in sizes:
        path = folder / f"orders-{records}"
        check_space(records, only, folder)
        about = {"parallel": cores, "prepare": lambda: clean_up(spark)}
        try:

            def write(path: Path = path, records: int = records) -> None:
                orders(spark, records).write.mode("overwrite").parquet(path.as_posix())

            results.measure("batch", f"write Parquet{workers}", records, write, **about)
            about["size"] = sum(file.stat().st_size for file in path.glob("*.parquet"))
            table = spark.read.parquet(path.as_posix())
            tests = {
                "group": table.groupBy("day").agg({"amount": "sum", "ref": "max"}),
                # The hint stops Spark from sending the small table to every worker, so that this
                # measures a join that moves both tables.
                "join": table.join(customers.hint("merge"), "customer")
                .groupBy("region")
                .agg({"amount": "sum", "ref": "max"}),
                "sort": table.orderBy("ref"),
            }
            for name in only:
                df = tests[name]
                results.measure(
                    "batch", f"{name} Parquet{workers}", records, lambda df=df: run_all(df), **about
                )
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
