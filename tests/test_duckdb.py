import decimal
from pathlib import Path

import pytest

from connectors import duckdb_connector as duck

TYPES_SQL = """
SELECT 1::UTINYINT AS tiny, 18446744073709551615::UBIGINT AS big,
       12345678901234567890123456789::HUGEINT AS huge,
       TIMESTAMP '2024-01-02 03:04:05' AS ts, DATE '2024-01-02' AS d,
       TIME '03:04:05' AS t, 'a'::ENUM('a', 'b') AS e, INTERVAL 1 DAY AS i,
       uuid() AS u, [1, 2] AS l, {'x': 1} AS s, NULL::VARCHAR AS n
"""


@pytest.fixture(scope="module", autouse=True)
def database(environment):
    missing = duck.health_check()
    assert missing.metadata["error_type"] == "FileNotFoundError"
    created = duck.duckdb_execute(
        {"sql": "CREATE TABLE sales AS SELECT i AS id, i % 5 AS region FROM range(1000) r(i)"}
    )
    assert created.row_count == 1000, created.metadata


def test_health_check():
    result = duck.health_check()
    assert result.ok, result.metadata
    assert "main.sales" in result.metadata["tables"]


@pytest.mark.parametrize("transfer", ["arrow", "parquet"])
def test_query_to_spark(spark, transfer):
    result = duck.duckdb_query(
        {
            "sql": "SELECT region, sum(id) AS total FROM sales GROUP BY region;",
            "transfer": transfer,
            "register_view": "totals",
            "preview_rows": 1,
        }
    )
    assert result.ok, result.metadata
    assert result.row_count == 5
    assert spark.sql("SELECT sum(total) FROM totals").first()[0] == sum(range(1000))
    if transfer == "parquet":
        assert Path(result.metadata["parquet_path"]).is_file()


@pytest.mark.parametrize("transfer", ["arrow", "parquet"])
def test_types_survive_transfer(spark, transfer):
    result = duck.duckdb_query({"sql": TYPES_SQL, "transfer": transfer})
    assert result.ok, result.metadata
    row = result.spark_df.first()
    assert row.big == decimal.Decimal(18446744073709551615)
    assert row.huge == decimal.Decimal(12345678901234567890123456789)
    assert str(row.ts) == "2024-01-02 03:04:05"
    assert (row.t, row.e, row.l, row.n) == ("03:04:05", "a", [1, 2], None)


@pytest.mark.parametrize("transfer", ["arrow", "parquet"])
def test_empty_result(spark, transfer):
    result = duck.duckdb_query({"sql": "FROM sales WHERE id < 0", "transfer": transfer})
    assert result.ok, result.metadata
    assert result.row_count == 0
    assert result.spark_df.columns == ["id", "region"]


@pytest.mark.parametrize("sql", ["DROP TABLE sales", "SELECT 1; SELECT 2", "SELEC 1"])
def test_query_rejects_other_sql(sql):
    assert not duck.duckdb_query({"sql": sql}).ok


def test_sql_cannot_read_other_files():
    path = Path(__file__).as_posix()
    result = duck.duckdb_query({"sql": f"SELECT * FROM read_text('{path}')"})
    assert result.metadata["error_type"] == "PermissionException"


def test_failed_execute_changes_nothing():
    failed = duck.duckdb_execute({"sql": "INSERT INTO sales VALUES (1, 1); SELECT * FROM missing"})
    assert not failed.ok
    assert duck.duckdb_execute({"sql": "UPDATE sales SET region = region"}).row_count == 1000
