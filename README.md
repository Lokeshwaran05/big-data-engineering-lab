# lakehouse-agent-bench

PostgreSQL, DuckDB and Redis connectors for benchmarking Spark. Each one can be called from
Python or exposed as a tool to an AI agent, and they all return the same `ConnectorResult`.

## Setup

Requires Python 3.10+ and Java 17 or 21. Spark downloads the PostgreSQL JDBC driver on first use.

```shell
pip install -e ".[dev]"
cp .env.example .env
```

Then put your own values in `.env`.

## Usage

```python
from connectors import postgres_connector, duckdb_connector, redis_connector

if postgres_connector.health_check().ok:
    result = postgres_connector.postgres_read(
        {
            "query": "SELECT id, amount FROM orders WHERE amount > 100",
            "partition_column": "id",
            "lower_bound": 1,
            "upper_bound": 1_000_000,
            "num_partitions": 8,
        }
    )
    result.spark_df.show()

    redis_connector.log_benchmark(
        {
            "run_id": "orders-pg-01",
            "metrics": {"engine": "postgres", "seconds": result.execution_time_sec},
        }
    )
```

For an agent, pass `tool_definitions()` to the model and run its calls with `invoke_tool`:

```python
from connectors import invoke_tool, tool_definitions

tools = tool_definitions()  # name, description and JSON input_schema for each tool
result = invoke_tool("duckdb_query", {"sql": "SELECT 42 AS answer", "preview_rows": 1})
reply = result.model_dump_json()  # Never includes the DataFrame
```

Errors are returned as `status="error"` with the reason in `metadata`, not raised. Tools pass
DataFrames to each other by name: set `register_view` on a read, then use it as `source_view`
in `postgres_write`.

### Spark session

Set `SPARK_WORKSPACE_DIR` in `.env` to the folder containing your `spark_session_manager.py`, and
the connectors create their session with its `get_spark_session()`. If it is empty, they build a
plain local session. A session that is already active is always reused.

The connectors add the PostgreSQL driver to sessions they create. If you create the session
yourself, for example from a preset, add the driver first:

```python
from connectors.spark import add_postgres_driver

add_postgres_driver()
spark = spark_light()  # The connectors now use this session
```

### Reading the timings

- `execution_time_sec` covers the whole call, including starting Spark if it is not running.
  Run a small query first to leave startup out of a benchmark.
- Spark reads lazily. `postgres_read` counts rows by default, but a count does not transfer every
  column. Set `cache` to time a full read.
- For DuckDB, `metadata.duckdb_time_sec` excludes the hand-off to Spark.

## Credentials

All connections are defined in [`connectors/connections.py`](connectors/connections.py), which
holds setting names and never values. The same variable names are used everywhere:

| Where | Source of values |
| --- | --- |
| Your machine | `.env`, which is git-ignored |
| CI | GitHub Actions Secrets `POSTGRES_PASSWORD` and `REDIS_PASSWORD` |
| Production | A secret manager that sets environment variables |

GitHub Secrets are only available inside GitHub Actions. They cannot be read from your machine, so
they do not replace `.env`. Add them under **Settings > Secrets and variables > Actions**. CI only
uses them for temporary containers, so choose new values, not your real passwords. CI also scans
the Git history for committed credentials.

If agents write the SQL, also connect with a database role that has only the permissions they
need. `postgres_read` uses a read-only session, but the role is the real boundary.

## Tests

```shell
pytest
```

The tests start a temporary PostgreSQL server (this needs `initdb` on `PATH`) and use fakeredis, so
they never touch the servers in your `.env`. CI runs the same tests against real PostgreSQL and
Redis containers.
