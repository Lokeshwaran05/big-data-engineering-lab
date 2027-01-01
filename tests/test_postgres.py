import json

import pytest

from connectors import postgres_connector as pg

PARTITIONING = {
    "partition_column": "id",
    "lower_bound": 1,
    "upper_bound": 1000,
    "num_partitions": 4,
}


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"table": "events", "query": "SELECT 1"},
        {"table": "events; DROP TABLE events"},
        {"query": "SELECT 1; DROP TABLE events"},
        {"table": "events", "partition_column": "id"},
        {"table": "events", **PARTITIONING, "upper_bound": 1},
        {"table": "events", **PARTITIONING, "upper_bound": "2024-01-01"},
        {"table": "events", "cache": True, "count_rows": False},
    ],
)
def test_invalid_read_arguments(arguments):
    assert pg.postgres_read(arguments).metadata["error_type"] == "ValidationError"


def test_health_check(postgres):
    result = pg.health_check()
    assert result.ok, result.metadata
    assert result.metadata["connections_available"] > 0


def test_health_check_reports_failure_without_password(postgres, monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "wrong-secret")
    result = pg.health_check()
    assert not result.ok
    assert "wrong-secret" not in result.model_dump_json()


def test_capacity_check_rejects_too_many_connections(postgres):
    with pytest.raises(RuntimeError, match="Lower num_partitions"):
        pg.check_connection_capacity(100_000)


def test_partitioned_read(postgres, spark):
    result = pg.postgres_read({"table": "public.events", **PARTITIONING})
    assert result.ok, result.metadata
    assert result.row_count == 1000
    assert result.execution_time_sec > 0
    assert result.spark_df.rdd.getNumPartitions() == 4


def test_date_partitions_keep_rows_outside_bounds(postgres, spark):
    result = pg.postgres_read(
        {
            "table": "events",
            "partition_column": "day",
            "lower_bound": "2024-02-01",
            "upper_bound": "2024-03-01",
            "num_partitions": 3,
        }
    )
    assert result.row_count == 1000, result.metadata


def test_query_pushdown_with_partitioning_and_trailing_comment(postgres, spark):
    result = pg.postgres_read(
        {
            "query": "SELECT id, name FROM events WHERE id <= 50 -- first fifty",
            **PARTITIONING,
            "register_view": "pushed",
            "preview_rows": 2,
        }
    )
    assert result.ok, result.metadata
    assert result.row_count == 50
    assert spark.table("pushed").count() == 50
    assert len(json.loads(result.model_dump_json())["metadata"]["preview"]) == 2


def test_lazy_read_has_no_row_count(postgres, spark):
    result = pg.postgres_read({"table": "events", "count_rows": False})
    assert result.ok and result.row_count is None


def test_read_session_cannot_modify_data(postgres, spark):
    created = pg.postgres_write({"table": "events_copy", "mode": "overwrite"}, df=spark.range(3))
    assert created.ok, created.metadata
    result = pg.postgres_read({"query": "SELECT setval('bench_seq', 5)"})
    assert not result.ok  # No such sequence yet.

    import psycopg

    from connectors.connections import PostgresConnection

    with psycopg.connect(**PostgresConnection.from_env().psycopg_kwargs()) as connection:
        connection.execute("DROP SEQUENCE IF EXISTS bench_seq")
        connection.execute("CREATE SEQUENCE bench_seq")
    result = pg.postgres_read({"query": "SELECT setval('bench_seq', 5) AS v"})
    assert not result.ok
    assert "read-only transaction" in result.metadata["error"]


def test_write_modes(postgres, spark):
    spark.range(10).createOrReplaceTempView("numbers")
    arguments = {"table": "events_copy", "source_view": "numbers"}
    assert pg.postgres_write({**arguments, "mode": "overwrite"}).row_count == 10
    assert pg.postgres_write({**arguments, "mode": "append"}).ok
    assert pg.postgres_read({"table": "events_copy"}).row_count == 20
    assert pg.postgres_write({**arguments, "mode": "overwrite"}).ok
    assert pg.postgres_read({"table": "events_copy"}).row_count == 10
    assert not pg.postgres_write({**arguments, "mode": "error"}).ok
    assert "exactly one source" in pg.postgres_write({"table": "x"}).metadata["error"]


def test_write_keeps_the_callers_cache(postgres, spark):
    result = pg.postgres_read({"table": "events", "cache": True, "register_view": "cached_events"})
    written = pg.postgres_write(
        {"table": "events_cached", "source_view": "cached_events", "mode": "overwrite"}
    )
    assert written.row_count == 1000, written.metadata
    assert result.spark_df.storageLevel.useMemory
    result.spark_df.unpersist()
