"""Streaming tests with Kafka: how fast a backlog is processed, and the delay at steady rates."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from benchmarks.batch import check
from benchmarks.results import Results
from connectors import kafka_connector
from connectors.connections import FilesConnection, KafkaConnection
from connectors.spark import get_spark

if TYPE_CHECKING:
    from confluent_kafka.admin import AdminClient

SCHEMA = "id BIGINT, customer INT, amount DOUBLE, note STRING"
WARM_UP = 15


def _admin() -> AdminClient:
    """Connect to Kafka. Requests sent before the connection is complete can be dropped."""
    from confluent_kafka.admin import AdminClient

    client = AdminClient(KafkaConnection.from_env().client_config())
    client.list_topics(timeout=30)
    return client


def _create_topic(name: str, partitions: int) -> None:
    from confluent_kafka.admin import NewTopic

    client = _admin()  # Kept in a variable: a discarded client never gets its answer.
    client.create_topics([NewTopic(name, partitions, 1)])[name].result(30)


@contextmanager
def _topics() -> Iterator[list[str]]:
    """Delete the topics in the list at the end, so that Kafka is not busy between measurements.

    A failure is only reported, so that it does not lose a result.
    """
    from confluent_kafka import KafkaException

    names: list[str] = []
    try:
        yield names
    finally:
        try:
            client = _admin()
            for deleted in (client.delete_topics(names) if names else {}).values():
                deleted.result(30)
        except (KafkaException, TimeoutError) as error:
            print(f"Could not delete the topics {names}: {error!r}", file=sys.stderr)


def backlog(results: Results, sizes: list[int], partitions: tuple[int, ...] = (1, 4)) -> None:
    """Fill a topic, then let the connector's stream process all of it."""
    with _topics() as topics:
        _backlog(results, sizes, partitions, topics)


def _backlog(
    results: Results, sizes: list[int], partitions: tuple[int, ...], topics: list[str]
) -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    for records in sizes:
        events = spark.range(records).selectExpr(
            "id",
            "CAST(id % 100000 AS INT) AS customer",
            "12.5D AS amount",
            "repeat('x', 140) AS note",
        )
        for count in partitions:
            topic = f"benchmark-{results.run}-{records}-{count}"
            _create_topic(topic, count)
            topics.append(topic)
            start = time.perf_counter()
            request = {"topic": topic, "key_column": "customer"}
            check(kafka_connector.kafka_write(request, df=events))
            seconds = time.perf_counter() - start
            results.add("streaming", "send to Kafka", records, seconds, parallel=count)

            attempt = iter(range(results.repeats))

            def process(topic: str = topic, records: int = records, attempt=attempt) -> None:
                name = f"{topic}-{next(attempt)}"
                request = {"topic": topic, "stream_name": name, "row_schema": SCHEMA}
                try:
                    result = check(kafka_connector.kafka_stream(request))
                finally:
                    folder = FilesConnection.from_env().resolve(f"streams/{name}")
                    shutil.rmtree(folder, ignore_errors=True)
                if result.row_count != records:
                    raise RuntimeError(f"Expected {records} events, got {result.row_count}")

            results.measure("streaming", "process backlog", records, process, parallel=count)


def steady(
    results: Results, rates: list[int], folder: Path, seconds: int = 60, partitions: int = 4
) -> None:
    """Send events at a fixed rate and measure the time from sending to being saved."""
    with _topics() as topics:
        _steady(results, rates, folder, seconds, partitions, topics)


def _steady(
    results: Results,
    rates: list[int],
    folder: Path,
    seconds: int,
    partitions: int,
    topics: list[str],
) -> None:
    from pyspark.sql import functions as F

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    for rate in rates:
        topic = f"benchmark-{results.run}-rate-{rate}"
        root = folder / topic
        _create_topic(topic, partitions)
        topics.append(topic)
        saved: dict[int, float] = {}

        def save(batch, number: int, root: Path = root, saved: dict = saved) -> None:
            batch.write.mode("overwrite").parquet((root / f"data/batch={number}").as_posix())
            saved[number] = time.time()

        source = (
            spark.readStream.format("kafka")
            .options(**KafkaConnection.from_env().spark_options())
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        query = (
            kafka_connector.decode(source, SCHEMA)
            .writeStream.foreachBatch(save)
            .option("checkpointLocation", (root / "checkpoint").as_posix())
            .trigger(processingTime="1 second")
            .start()
        )
        try:
            command = [sys.executable, "-m", "benchmarks.producer", topic, str(rate), str(seconds)]
            output = subprocess.run(command, capture_output=True, text=True, check=True).stdout
            sender = json.loads(output)
            behind = time.perf_counter()
            query.processAllAvailable()
            behind = time.perf_counter() - behind
        finally:
            query.stop()

        events = spark.read.parquet((root / "data").as_posix())
        times = spark.createDataFrame(list(saved.items()), "batch INT, saved DOUBLE")
        delay = F.col("saved") - F.col("_timestamp").cast("double")
        row = (
            events.join(F.broadcast(times), "batch")
            .select("_timestamp", delay.alias("delay"))
            .agg(
                F.count("*").alias("received"),
                *(
                    F.expr(
                        f"percentile_approx(delay, {p}) FILTER "
                        f"(WHERE CAST(_timestamp AS DOUBLE) >= {sender['start'] + WARM_UP})"
                    ).alias(name)
                    for name, p in (("p50", 0.5), ("p99", 0.99))
                ),
            )
            .first()
        )
        shutil.rmtree(root, ignore_errors=True)
        if sender["failed"] or row.received != sender["sent"]:
            raise RuntimeError(f"Sent {sender}, but received {row.received} events")
        results.add(
            "streaming",
            f"steady {rate:,} a second",
            sender["sent"],
            sender["seconds"],
            parallel=partitions,
            p50=round(row.p50, 2),
            p99=round(row.p99, 2),
            catch_up=round(behind, 2),
        )
