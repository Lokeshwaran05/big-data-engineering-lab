"""Round trips against real servers, started with docker-compose.yml.

Each test runs only if its service is named in TEST_SERVICES, e.g.
TEST_SERVICES=mysql,clickhouse. SPARK_CONNECTORS must list the packages they need.
"""

import os
import threading
import time

import pytest

from connectors import (
    cassandra_connector,
    clickhouse_connector,
    debezium_connector,
    filesystem_connector,
    ignite_connector,
    kafka_connector,
    memcached_connector,
    milvus_connector,
    mongodb_connector,
    mqtt_connector,
    mysql_connector,
    neo4j_connector,
    object_storage_connector,
    opensearch_connector,
    pgvector_connector,
    pulsar_connector,
    qdrant_connector,
    trino_connector,
    valkey_connector,
)
from connectors.connections import CassandraConnection, IgniteConnection, S3Connection
from connectors.spark import PACKAGES
from samples.databases import CUSTOMERS, DATABASES, customers

ENABLED = set(filter(None, os.environ.get("TEST_SERVICES", "").split(",")))


def service(*names):
    return pytest.mark.skipif(not set(names) <= ENABLED, reason="not in TEST_SERVICES")


def variant(name, **env):
    """One server to run a test against, with the settings that select it."""
    return pytest.param(env, id=name, marks=service(name))


def wait_for(health_check, seconds=150):
    deadline = time.monotonic() + seconds
    while not (result := health_check()).ok:
        if time.monotonic() > deadline:
            pytest.fail(f"not ready: {result.metadata}")
        time.sleep(3)
    return result


def check(result):
    assert result.ok, result.metadata
    return result


@pytest.fixture
def env(request, monkeypatch):
    for name, value in request.param.items():
        monkeypatch.setenv(name, value)


@pytest.fixture
def people(spark):
    """Includes a null, a decimal and a date, which drivers often handle differently."""
    spark.sql(
        "SELECT CAST(id AS INT) AS id, IF(id = 3, NULL, concat('user', id)) AS name, "
        "CAST(id AS DECIMAL(10, 2)) AS amount, date_add(date '2024-01-01', CAST(id AS INT)) AS day "
        "FROM range(1, 101)"
    ).createOrReplaceTempView("people")
    return "people"


def assert_people(df):
    from pyspark.sql import functions as F

    row = df.agg(F.count("*"), F.sum("id"), F.sum("amount"), F.min("day"), F.count("name")).first()
    assert (row[0], row[1], float(row[2]), str(row[3])[:10], row[4]) == (
        100,
        5050,
        5050.0,
        "2024-01-02",
        99,
    )


PARTITIONS = {"partition_column": "id", "lower_bound": 1, "upper_bound": 100, "num_partitions": 4}

# --- SQL ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "env", [variant("mysql"), variant("mariadb", MYSQL_PORT="3307")], indirect=True
)
def test_mysql(env, people):
    assert wait_for(mysql_connector.health_check).metadata["binlog"]["position"] > 0
    write = {"table": "people", "source_view": people, "mode": "overwrite"}
    check(mysql_connector.mysql_write(write))
    result = check(mysql_connector.mysql_read({"table": "people", **PARTITIONS}))
    assert result.spark_df.rdd.getNumPartitions() == 4
    assert_people(result.spark_df)
    pushed = mysql_connector.mysql_read({"query": "SELECT id FROM people WHERE id <= 10 -- ten"})
    assert check(pushed).row_count == 10


@service("clickhouse")
def test_clickhouse(people):
    wait_for(clickhouse_connector.health_check)
    write = {"table": "people", "source_view": people, "mode": "overwrite", "order_by": ["id"]}
    check(clickhouse_connector.clickhouse_write(write))
    check(clickhouse_connector.clickhouse_write(write))
    result = check(clickhouse_connector.clickhouse_read({"table": "people", **PARTITIONS}))
    assert_people(result.spark_df)
    query = "SELECT count() AS n FROM people WHERE id <= 10"
    assert check(clickhouse_connector.clickhouse_read({"query": query})).spark_df.first().n == 10
    assert not clickhouse_connector.clickhouse_write({**write, "mode": "error"}).ok
    for column in ("nope", "name"):  # Missing, and containing a null.
        assert not clickhouse_connector.clickhouse_write({**write, "order_by": [column]}).ok
    assert check(clickhouse_connector.clickhouse_read({"table": "people"})).row_count == 100


@service("trino")
def test_trino(spark):
    wait_for(trino_connector.health_check)
    query = (
        "SELECT n.name AS nation, r.name AS region FROM tpch.tiny.nation n "
        "JOIN tpch.tiny.region r ON n.regionkey = r.regionkey"
    )
    assert check(trino_connector.trino_read({"query": query, "preview_rows": 1})).row_count == 25
    table = {"table": "tpch.tiny.orders", "partition_column": "orderkey"}
    bounds = {"lower_bound": 1, "upper_bound": 60000, "num_partitions": 3}
    assert check(trino_connector.trino_read({**table, **bounds})).row_count == 15000


@service("ignite")
def test_ignite(spark, people):
    wait_for(ignite_connector.health_check)
    options = IgniteConnection.from_env().jdbc_options()
    loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass(PACKAGES["ignite"].check_class).newInstance()
    connection = driver.connect(options["url"], spark._jvm.java.util.Properties())
    statement = connection.createStatement()
    statement.execute("DROP TABLE IF EXISTS people")
    statement.execute(
        "CREATE TABLE people (id INT PRIMARY KEY, name VARCHAR, amount DECIMAL(10, 2), day DATE)"
    )
    connection.close()
    check(ignite_connector.ignite_write({"table": "people", "source_view": people}))
    assert_people(check(ignite_connector.ignite_read({"table": "people", **PARTITIONS})).spark_df)


# --- Caches ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "env", [variant("valkey"), variant("dragonfly", VALKEY_PORT="6381")], indirect=True
)
def test_valkey(env):
    wait_for(valkey_connector.health_check)
    check(
        valkey_connector.valkey_write({"key": "mark", "mapping": {"offset": 7}, "ttl_seconds": 60})
    )
    assert valkey_connector.valkey_read({"key": "mark"}).metadata["value"] == {"offset": "7"}


@service("memcached")
def test_memcached(people):
    wait_for(memcached_connector.health_check)
    check(memcached_connector.memcached_write({"entries": {"a": "é"}, "ttl_seconds": 60}))
    rows = {"source_view": people, "key_column": "id"}
    assert check(memcached_connector.memcached_write(rows)).row_count == 100
    result = check(memcached_connector.memcached_read({"keys": ["a", "7", "missing"]}))
    assert result.metadata["values"]["a"] == "é"
    assert '"user7"' in result.metadata["values"]["7"]
    assert result.metadata["missing"] == ["missing"]


# --- NoSQL and search --------------------------------------------------------------------


@service("mongodb")
def test_mongodb(spark):
    wait_for(mongodb_connector.health_check)
    df = spark.sql(
        "SELECT id AS _id, struct(concat('c', id) AS city) AS address, array(1, 2) AS tags "
        "FROM range(10)"
    )
    check(mongodb_connector.mongodb_write({"collection": "people", "mode": "overwrite"}, df=df))
    check(mongodb_connector.mongodb_write({"collection": "people"}, df=df))  # Replaces by _id.
    read = {"collection": "people", "pipeline": [{"$match": {"_id": {"$lt": 4}}}]}
    assert check(mongodb_connector.mongodb_read(read)).row_count == 4
    result = check(mongodb_connector.mongodb_read({**read, "flatten": True, "explode": "tags"}))
    assert result.row_count == 8
    assert "address_city" in result.spark_df.columns


@pytest.mark.parametrize(
    "env", [variant("cassandra"), variant("scylla", CASSANDRA_PORT="9043")], indirect=True
)
def test_cassandra(env, people):
    from cassandra.cluster import Cluster

    wait_for(cassandra_connector.health_check)
    settings = CassandraConnection.from_env()
    with Cluster([settings.host], port=settings.port) as cluster:
        session = cluster.connect()
        session.execute(
            "CREATE KEYSPACE IF NOT EXISTS bench WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
        )
        session.execute(
            "CREATE TABLE IF NOT EXISTS bench.people "
            "(id int PRIMARY KEY, name text, amount decimal, day date)"
        )
    check(cassandra_connector.cassandra_write({"table": "people", "source_view": people}))
    assert_people(check(cassandra_connector.cassandra_read({"table": "people"})).spark_df)
    some = check(cassandra_connector.cassandra_read({"table": "people", "columns": ["id"]}))
    assert some.spark_df.columns == ["id"]
    assert "people" in cassandra_connector.cassandra_read({"table": "nope"}).metadata["error"]


@service("neo4j")
def test_neo4j(spark):
    wait_for(neo4j_connector.health_check)
    nodes = spark.sql("SELECT id, concat('p', id) AS name FROM range(10)")
    edges = spark.sql("SELECT id AS a, id + 1 AS b, 2020 AS since FROM range(9)")
    for _ in range(2):  # Repeating a write must not duplicate anything.
        check(neo4j_connector.neo4j_write({"label": "Person", "key_column": "id"}, df=nodes))
        relationship = {
            "relationship": "KNOWS",
            "source_label": "Person",
            "source_key": "a:id",
            "target_label": "Person",
            "target_key": "b:id",
        }
        check(neo4j_connector.neo4j_write(relationship, df=edges))
    assert check(neo4j_connector.neo4j_read({"label": "Person"})).row_count == 10
    query = (
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) "
        "RETURN a.name AS source, b.name AS target, r.since AS since"
    )
    result = check(neo4j_connector.neo4j_read({"query": query}))
    assert result.row_count == 9
    assert result.spark_df.first().since == 2020
    assert not neo4j_connector.neo4j_read({"query": "CREATE (n:Bad) RETURN n.x AS x"}).ok


@pytest.mark.parametrize(
    "env",
    [variant("opensearch"), variant("elasticsearch", OPENSEARCH_URL="http://localhost:9201")],
    indirect=True,
)
def test_opensearch(env, people):
    wait_for(opensearch_connector.health_check)
    write = {"index": "people", "source_view": people, "id_column": "id"}
    check(opensearch_connector.opensearch_write(write))
    check(opensearch_connector.opensearch_write(write))
    read = {"index": "people", "scroll_size": 30}
    result = check(opensearch_connector.opensearch_read(read))
    assert result.row_count == 100 and not result.metadata["truncated"]
    assert opensearch_connector.opensearch_read({**read, "max_rows": 40}).metadata["truncated"]
    some = {**read, "query": {"range": {"id": {"lte": 5}}}, "fields": ["id"]}
    some = check(opensearch_connector.opensearch_read(some))
    assert (some.row_count, sorted(some.spark_df.columns)) == (5, ["_id", "id"])


@pytest.mark.parametrize(
    ("connector", "name"),
    [
        pytest.param(qdrant_connector, "qdrant", marks=service("qdrant")),
        pytest.param(pgvector_connector, "pgvector", marks=service("pgvector")),
        pytest.param(milvus_connector, "milvus", marks=service("milvus")),
    ],
)
def test_vectors(spark, connector, name):
    wait_for(connector.health_check)
    write, search = getattr(connector, f"{name}_write"), getattr(connector, f"{name}_search")
    df = spark.sql(
        "SELECT concat('doc', id) AS id, array(cos(id / 10), sin(id / 10), 0.0) AS embedding, "
        "concat('text ', id) AS text FROM range(30)"
    )
    for _ in range(2):  # Repeating a write must replace, not duplicate.
        assert check(write({"collection": "documents"}, df=df)).row_count == 30
    result = check(search({"collection": "documents", "vector": [1, 0, 0], "limit": 3}))
    rows = result.spark_df.collect()
    assert [row.id for row in rows] == ["doc0", "doc1", "doc2"]
    assert rows[0].score == pytest.approx(1, abs=1e-4)
    assert rows[0].text == "text 0"


# --- Object storage ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "env",
    [variant("minio"), variant("seaweedfs", S3_ENDPOINT="http://localhost:8333")],
    indirect=True,
)
def test_object_storage(env, people):
    import boto3

    wait_for(object_storage_connector.health_check)
    settings = S3Connection.from_env()
    client = boto3.client(
        "s3",
        endpoint_url=settings.endpoint,
        region_name=settings.region,
        aws_access_key_id=settings.secret("access_key"),
        aws_secret_access_key=settings.secret("secret_key"),
    )
    bucket = "bench-seaweedfs" if "8333" in settings.endpoint else "bench-minio"
    client.create_bucket(Bucket=bucket)
    write = {"path": f"{bucket}/people", "source_view": people, "num_files": 10}
    check(object_storage_connector.object_storage_write({**write, "mode": "overwrite"}))
    result = check(object_storage_connector.object_storage_read({"path": f"{bucket}/people"}))
    assert result.metadata["files"] == 10
    assert_people(result.spark_df)


@service("minio")
def test_avro_files(people):
    arguments = {"path": "people-avro", "format": "avro"}
    check(filesystem_connector.filesystem_write({**arguments, "source_view": people}))
    assert_people(check(filesystem_connector.filesystem_read(arguments)).spark_df)


# --- Streaming ---------------------------------------------------------------------------

KAFKA = pytest.mark.parametrize(
    "env",
    [variant("kafka"), variant("redpanda", KAFKA_BOOTSTRAP_SERVERS="localhost:19092")],
    indirect=True,
)


@KAFKA
def test_kafka(env, spark, request):
    wait_for(kafka_connector.health_check)
    broker = request.node.callspec.id
    schema = "id INT, at TIMESTAMP"
    df = spark.sql(
        "SELECT id, timestamp '2024-01-01' + make_dt_interval(0, 0, id) AS at FROM range(10)"
    )
    write = {"topic": "events", "key_column": "id"}
    check(kafka_connector.kafka_write(write, df=df))
    result = check(kafka_connector.kafka_read({"topic": "events", "row_schema": schema}))
    assert result.row_count == 10
    assert result.spark_df.agg({"id": "sum"}).first()[0] == 45
    assert check(kafka_connector.kafka_read({"topic": "events"})).spark_df.first().value[0] == "{"

    stream = {"topic": "events", "stream_name": f"raw-{broker}", "row_schema": schema}
    first = check(kafka_connector.kafka_stream(stream))
    assert (first.row_count, first.spark_df.count()) == (10, 10)
    assert check(kafka_connector.kafka_stream(stream)).row_count == 0  # Nothing new.
    check(kafka_connector.kafka_write(write, df=df))
    second = check(kafka_connector.kafka_stream(stream))
    assert (second.row_count, second.spark_df.count()) == (10, 20)

    windows = {
        **stream,
        "stream_name": f"windows-{broker}",
        "event_time_column": "at",
        "window": "2 minutes",
        "watermark": "1 minute",
    }
    counts = check(kafka_connector.kafka_stream(windows)).spark_df.collect()
    assert counts and all(row["count"] == 4 for row in counts)  # Two per minute, sent twice.


@KAFKA
def test_benchmark_topics(env):
    """Topics are really created, and deleted at the end."""
    from benchmarks import streaming

    wait_for(kafka_connector.health_check)
    name = "benchmark-topic-test"
    with streaming._topics() as topics:
        streaming._create_topic(name, 3)
        topics.append(name)
        client = streaming._admin()
        assert len(client.list_topics(timeout=30).topics[name].partitions) == 3
    wait_until_gone = time.monotonic() + 30
    while name in client.list_topics(timeout=30).topics:
        assert time.monotonic() < wait_until_gone
        time.sleep(0.5)


@KAFKA
def test_debezium_events(env, spark):
    """Uses hand-written events in Debezium's format, not a running Debezium server."""
    wait_for(debezium_connector.health_check)
    events = [
        ("1", '{"op":"c","ts_ms":1,"before":null,"after":{"id":1,"name":"a"}}'),
        ("1", '{"op":"u","ts_ms":2,"before":{"id":1,"name":"a"},"after":{"id":1,"name":"b"}}'),
        ("2", '{"payload":{"op":"r","ts_ms":3,"before":null,"after":{"id":2,"name":"c"}}}'),
        ("2", '{"payload":{"op":"d","ts_ms":4,"before":{"id":2,"name":"c"},"after":null}}'),
        ("2", None),
    ]
    from connectors.connections import KafkaConnection

    (
        spark.createDataFrame(events, "key STRING, value STRING")
        .coalesce(1)
        .write.format("kafka")
        .options(**KafkaConnection.from_env().spark_options())
        .option("topic", "shop.public.orders")
        .save()
    )
    read = {"topic": "shop.public.orders", "row_schema": "id INT, name STRING"}
    everything = check(debezium_connector.debezium_read(read))
    assert everything.metadata["operations"] == {"c": 1, "u": 1, "r": 1, "d": 1}
    newest = check(debezium_connector.debezium_read({**read, "key_columns": ["id"]}))
    rows = {row.id: (row["_op"], row.name) for row in newest.spark_df.collect()}
    assert rows == {1: ("u", "b"), 2: ("d", "c")}


@service("pulsar")
def test_pulsar(spark):
    wait_for(pulsar_connector.health_check)
    time.sleep(5)  # The admin API answers slightly before the default namespace exists.
    df = spark.sql("SELECT CAST(id AS INT) AS id FROM range(10)")
    check(pulsar_connector.pulsar_write({"topic": "events"}, df=df))
    result = check(pulsar_connector.pulsar_read({"topic": "events", "row_schema": "id INT"}))
    assert result.row_count == 10
    assert result.spark_df.agg({"id": "sum"}).first()[0] == 45


@service("mosquitto")
def test_mqtt(spark):
    wait_for(mqtt_connector.health_check)
    df = spark.sql("SELECT id, 21.5 AS temperature FROM range(20)").cache()
    df.count()
    results = []
    read = {"topic": "sensors/#", "max_messages": 20, "duration_seconds": 30}
    reader = threading.Thread(
        target=lambda: results.append(mqtt_connector.mqtt_read(read, spark=spark))
    )
    reader.start()
    time.sleep(3)
    check(mqtt_connector.mqtt_write({"topic": "sensors/room1"}, df=df))
    reader.join()
    assert check(results[0]).row_count == 20
    assert results[0].spark_df.first().topic == "sensors/room1"
    nothing = {"topic": "quiet", "duration_seconds": 1}
    assert check(mqtt_connector.mqtt_read(nothing)).row_count == 0


# --- Sample data -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        pytest.param(name, marks=service(name))
        for name in DATABASES
        if name not in ("postgres", "redis", "duckdb")  # Covered by running the notebook.
    ],
)
def test_sample_data_can_be_loaded_twice(spark, name):
    wait_for(DATABASES[name].health_check)
    for _ in range(2):
        result = check(DATABASES[name].load(customers(spark)))
    assert result.row_count == (None if name == "trino" else len(CUSTOMERS))
