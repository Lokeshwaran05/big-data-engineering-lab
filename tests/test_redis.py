import time

import pytest

from connectors import redis_connector as rc

pytestmark = pytest.mark.usefixtures("redis_server")


def test_health_check():
    result = rc.health_check()
    assert result.ok, result.metadata
    assert result.metadata["latency_ms"] >= 0


def test_health_check_failure(monkeypatch):
    monkeypatch.setenv("REDIS_PORT", "1")
    assert rc.health_check().metadata["error_type"] in ("ConnectionError", "TimeoutError")


def test_string_round_trip_and_ttl():
    assert rc.redis_write({"key": "state", "value": "running", "ttl_seconds": 1}).ok
    assert rc.redis_read({"key": "state"}).metadata["value"] == "running"
    time.sleep(1.2)
    expired = rc.redis_read({"key": "state"})
    assert expired.ok and expired.row_count == 0 and expired.metadata["value"] is None


def test_hash_merges_fields():
    rc.redis_write({"key": "job", "mapping": {"step": "read", "rows": 5}, "ttl_seconds": 60})
    rc.redis_write({"key": "job", "mapping": {"step": "write", "tags": ["a"]}, "ttl_seconds": 60})
    result = rc.redis_read({"key": "job"})
    assert result.row_count == 3
    assert result.metadata["value"] == {"step": "write", "rows": "5", "tags": '["a"]'}


def test_write_needs_exactly_one_value():
    assert not rc.redis_write({"key": "k"}).ok
    assert not rc.redis_write({"key": "k", "value": "v", "mapping": {"a": 1}}).ok


def test_benchmark_runs_are_listed_newest_first():
    for run_id in ("first", "second"):
        assert rc.log_benchmark({"run_id": run_id, "metrics": {"seconds": 1.5}}).ok
        time.sleep(0.01)
    runs = rc.list_benchmarks({"limit": 2}).metadata["runs"]
    assert [run["run_id"] for run in runs] == ["second", "first"]
    assert runs[0]["seconds"] == "1.5" and runs[0]["logged_at"]
