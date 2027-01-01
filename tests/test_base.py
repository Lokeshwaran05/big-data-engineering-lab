import json

from pydantic import SecretStr

from connectors import ConnectorResult, Status, invoke_tool, tool_definitions
from connectors.connections import PostgresConnection, redact


def test_result_serialization_omits_dataframe():
    result = ConnectorResult(status=Status.SUCCESS, row_count=1, spark_df=object())
    assert set(json.loads(result.model_dump_json())) == {
        "status",
        "row_count",
        "execution_time_sec",
        "metadata",
    }


def test_tool_definitions_are_json_and_described():
    tools = {tool["name"]: tool for tool in json.loads(json.dumps(tool_definitions()))}
    assert set(tools) == {
        "postgres_health_check",
        "postgres_read",
        "postgres_write",
        "duckdb_health_check",
        "duckdb_query",
        "duckdb_execute",
        "redis_health_check",
        "redis_write",
        "redis_read",
        "redis_log_benchmark",
        "redis_list_benchmarks",
    }
    for tool in tools.values():
        assert tool["description"]
        assert tool["input_schema"]["type"] == "object"


def test_bad_calls_return_errors_instead_of_raising():
    assert "Unknown tool" in invoke_tool("nope").metadata["error"]
    unexpected = invoke_tool("redis_health_check", {"host": "elsewhere"})
    assert unexpected.metadata["error_type"] == "ValidationError"


def test_secrets_are_hidden(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "hunter2")
    assert redact("login with hunter2 failed") == "login with *** failed"
    settings = PostgresConnection(password=SecretStr("hunter2"))
    assert "hunter2" not in repr(settings) + settings.jdbc_url
