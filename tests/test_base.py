import json

import pytest
from pydantic import SecretStr

from connectors import ConnectorResult, Status, invoke_tool, tool_definitions
from connectors.connections import KafkaConnection, MongoDBConnection, PostgresConnection, redact


def test_result_serialization_omits_dataframe():
    result = ConnectorResult(status=Status.SUCCESS, row_count=1, spark_df=object())
    assert set(json.loads(result.model_dump_json())) == {
        "status",
        "row_count",
        "execution_time_sec",
        "metadata",
    }


def test_tool_definitions_are_json_and_described():
    tools = json.loads(json.dumps(tool_definitions()))
    for tool in tools:
        assert tool["description"]
        assert tool["input_schema"]["type"] == "object"
    checks = [tool["name"] for tool in tools if tool["name"].endswith("_health_check")]
    assert len(checks) == 27  # Every connector has one.


def test_tool_definitions_can_be_limited_to_some_connectors():
    names = {tool["name"] for tool in tool_definitions(["trino", "object_storage"])}
    assert names == {
        "trino_health_check",
        "trino_read",
        "object_storage_health_check",
        "object_storage_read",
        "object_storage_write",
    }
    with pytest.raises(ValueError, match="Unknown connectors"):
        tool_definitions(["oracle"])


def test_bad_calls_return_errors_instead_of_raising():
    assert "Unknown tool" in invoke_tool("nope").metadata["error"]
    unexpected = invoke_tool("redis_health_check", {"host": "elsewhere"})
    assert unexpected.metadata["error_type"] == "ValidationError"


def test_secrets_are_hidden(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "hunter2")
    assert redact("login with hunter2 failed") == "login with *** failed"
    settings = PostgresConnection(password=SecretStr("hunter2"))
    assert "hunter2" not in repr(settings) + settings.jdbc_url


def test_every_secret_is_redacted_also_when_url_encoded(monkeypatch):
    monkeypatch.setenv("MONGODB_PASSWORD", "p@ss/word")
    monkeypatch.setenv("S3_SECRET_KEY", "s3-key")
    monkeypatch.setenv("MONGODB_USER", "app")
    uri = MongoDBConnection.from_env().full_uri()
    assert "p%40ss%2Fword" in uri
    assert redact(f"{uri} s3-key") == "mongodb://app:***@localhost:27017/ ***"


def test_kafka_password_is_escaped_in_jaas_config():
    settings = KafkaConnection(
        security_protocol="SASL_SSL", user="app", password=SecretStr('a"b\\c')
    )
    jaas = settings.spark_options()["kafka.sasl.jaas.config"]
    assert jaas.endswith('password="a\\"b\\\\c";')
