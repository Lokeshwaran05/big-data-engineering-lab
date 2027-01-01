import os

import pytest
from pyspark.sql import SparkSession

from connectors.spark import PACKAGES, add_packages, get_spark


@pytest.fixture(autouse=True)
def no_active_session(monkeypatch):
    monkeypatch.setattr(SparkSession, "getActiveSession", lambda: None)
    monkeypatch.setenv("PYSPARK_SUBMIT_ARGS", "")


def test_workspace_session_manager_is_used(monkeypatch, tmp_path, capsys):
    (tmp_path / "spark_session_manager.py").write_text(
        "def get_spark_session(app_name):\n    print('\u2713 running')\n    return app_name\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("SPARK_WORKSPACE_DIR", str(tmp_path))
    monkeypatch.setenv("SPARK_CONNECTORS", "postgres, kafka")
    assert get_spark() == "lakehouse-agent-bench"
    for name in ("postgres", "kafka"):
        assert PACKAGES[name].coordinates in os.environ["PYSPARK_SUBMIT_ARGS"]
    assert capsys.readouterr().out == ""


def test_wrong_workspace_is_reported(monkeypatch, tmp_path):
    monkeypatch.setenv("SPARK_WORKSPACE_DIR", str(tmp_path))
    with pytest.raises(FileNotFoundError, match="SPARK_WORKSPACE_DIR"):
        get_spark()


def test_unknown_package_is_reported():
    with pytest.raises(ValueError, match="oracle"):
        add_packages("oracle")
