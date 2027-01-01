import pytest

from benchmarks import api, batch
from benchmarks.__main__ import sizes
from benchmarks.results import Results


@pytest.fixture
def results(tmp_path):
    store = Results(tmp_path / "results.duckdb", repeats=2)
    yield store
    store.database.close()


def test_sizes():
    assert sizes("500,10k,2M,1b") == [500, 10_000, 2_000_000, 1_000_000_000]
    with pytest.raises(ValueError):
        sizes("0")


def test_medians(results):
    for seconds in (1.0, 2.0, 9.0):
        results.add("batch", "x", 100, seconds, size=4_000_000)
    (row,) = results.medians()
    assert (row["runs"], row["seconds"], row["per_second"], row["mb_per_second"]) == (3, 2, 50, 2)


def test_api(results):
    api.run(results, [3000], parallel=(1, 4))
    assert [(r["records"], r["parallel"], r["runs"]) for r in results.medians()] == [
        (3000, 1, 2),
        (3000, 4, 2),
    ]


def test_rest_connector(results, spark):
    api.connector(results, [2000])
    assert {row["test"] for row in results.medians()} == {
        "REST connector read",
        "REST connector webhook",
    }


def test_orders_are_repeatable(spark):
    rows = batch.orders(spark, 1000)
    assert rows.count() == rows.distinct().count() == 1000
    assert rows.exceptAll(batch.orders(spark, 1000)).isEmpty()


def test_files(results, spark, spark_files, tmp_path):
    batch.files(results, [2000], tmp_path, ("group", "sort"))
    tests = {row["test"] for row in results.medians()}
    assert tests == {"write Parquet", "group Parquet", "sort Parquet"}
    assert not list(tmp_path.glob("orders-*"))


def test_a_full_disk_is_prevented(tmp_path):
    with pytest.raises(RuntimeError, match="GB free"):
        batch.check_space(10**15, ("group",), tmp_path)
    batch.check_space(1000, ("sort",), tmp_path)
