# lakehouse-agent-bench

27 data source connectors for benchmarking Spark. Each one can be called from Python or exposed as
a tool to an AI agent, and they all return the same `ConnectorResult`.

## Setup

Requires Python 3.11+ and Java 17 or 21. The JVM packages are for Spark 4.3.

```shell
uv pip install -e ".[all,dev,notebook]"
cp .env.example .env
```

Plain `pip` also works, but takes much longer to choose compatible versions.

Put your values in `.env`. In `SPARK_CONNECTORS`, list the JVM packages you need, for example
`postgres,kafka`. Spark downloads them when it starts, and they cannot be added later.

On Windows, Spark needs both `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin`, with that
folder on `PATH`. Without `hadoop.dll`, everything that writes files with Spark fails, including
`filesystem_write`, `dlt_read` and `kafka_stream`.

## Connectors

| Source | Tools | How it reaches Spark | Package for `SPARK_CONNECTORS` |
| --- | --- | --- | --- |
| PostgreSQL | `postgres_read`, `postgres_write` | JDBC | `postgres` |
| MySQL, MariaDB | `mysql_read`, `mysql_write` | JDBC | `mysql` |
| ClickHouse | `clickhouse_read`, `clickhouse_write` | JDBC | `clickhouse` |
| Trino | `trino_read` | JDBC | `trino` |
| Apache Ignite 2 | `ignite_read`, `ignite_write` | JDBC | `ignite` |
| DuckDB | `duckdb_query`, `duckdb_execute` | Arrow or Parquet | |
| Redis | `redis_read`, `redis_write`, `redis_log_benchmark`, `redis_list_benchmarks` | Not loaded into Spark | |
| Valkey, DragonflyDB | `valkey_read`, `valkey_write` | Not loaded into Spark | |
| Memcached | `memcached_read`, `memcached_write` | Writes from a view | |
| MongoDB | `mongodb_read`, `mongodb_write` | Spark connector | `mongodb` |
| Cassandra, ScyllaDB | `cassandra_read`, `cassandra_write` | Driver process | |
| Neo4j | `neo4j_read`, `neo4j_write` | Spark connector | `neo4j` |
| OpenSearch, Elasticsearch | `opensearch_read`, `opensearch_write` | Driver process | |
| Qdrant | `qdrant_search`, `qdrant_write` | Driver process | |
| Milvus | `milvus_search`, `milvus_write` | Driver process | |
| pgvector | `pgvector_search`, `pgvector_write` | Driver process | |
| Local files | `filesystem_read`, `filesystem_write` | Native | `avro` for Avro |
| MinIO, SeaweedFS, Ozone, S3 | `object_storage_read`, `object_storage_write` | Native (`s3a://`) | `s3` |
| Kafka, Redpanda | `kafka_read`, `kafka_write`, `kafka_stream` | Spark connector | `kafka` |
| Debezium | `debezium_read` | Spark connector | `kafka` |
| Apache Pulsar | `pulsar_read`, `pulsar_write` | Spark connector | `pulsar` |
| Mosquitto (MQTT) | `mqtt_read`, `mqtt_write` | Driver process | |
| REST, webhooks | `rest_read`, `rest_write` | Driver process | |
| GraphQL | `graphql_read` | Driver process | |
| Arrow Flight | `flight_read`, `flight_write` | Arrow | |
| dlt | `dlt_read` | Parquet | |
| Meltano | `meltano_read` | Driver process | |

Every connector also has a health check, such as `mysql_health_check`, that does not start Spark.

`rest_read` fetches pages found by number or offset in parallel. Set `REST_PARALLEL_REQUESTS`
(default 8) and `REST_REQUESTS_PER_SECOND` to what the provider allows. Cursor and link pages are
fetched one by one, because each one says where the next one is.

"Driver process" means the rows pass through the memory of the Python process, so those connectors
suit small and medium data and do not measure Spark's parallel reading. They are used where no
Spark connector supports Spark 4:

- **Cassandra, ScyllaDB and Ignite:** their Spark connectors were last released for Spark 3.
- **ClickHouse:** the native connector does not support Spark 4.3 yet, so this uses JDBC.

Only `kafka_stream` processes a stream continuously from a saved position. The other streaming
sources are read in one go.

## Usage

```python
from connectors import postgres_connector, redis_connector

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

For an agent, pass `tool_definitions()` to the model and run its calls with `invoke_tool`. Name the
connectors it needs, because models choose worse from a list of 79 tools:

```python
from connectors import invoke_tool, tool_definitions

tools = tool_definitions(["duckdb", "kafka"])  # name, description and JSON input_schema
result = invoke_tool("duckdb_query", {"sql": "SELECT 42 AS answer", "preview_rows": 1})
reply = result.model_dump_json()  # Never includes the DataFrame
```

Errors are returned as `status="error"` with the reason in `metadata`, not raised. Tools pass
DataFrames to each other by name: set `register_view` on a read, then use it as `source_view` in a
write to any other system.

### Sample notebook

[`notebooks/sample_databases.ipynb`](notebooks/sample_databases.ipynb) writes five sample customers
to every database that is running and reads them back. It only touches tables whose names start
with `sample`, and skips databases that are not available.

### Spark session

Set `SPARK_WORKSPACE_DIR` in `.env` to the folder containing your `spark_session_manager.py`, and
the connectors create their session with its `get_spark_session()`. If it is empty, they build a
plain local session. A session that is already active is always reused.

If you create the session yourself, for example from a preset, add the packages first:

```python
from connectors.spark import add_packages

add_packages("postgres", "kafka")
spark = spark_light()  # The connectors now use this session
```

### Reading the timings

- `execution_time_sec` covers the whole call, including starting Spark if it is not running.
  Run a small query first to leave startup out of a benchmark.
- Spark reads lazily. The JDBC tools count rows by default, but a count does not transfer every
  column. Set `cache` to time a full read.
- For DuckDB, `metadata.duckdb_time_sec` excludes the hand-off to Spark.

## Local services

`docker-compose.yml` has a service for each server-based source, in groups. Start one group at a
time, because all of them together need far more memory than a laptop has:

```shell
docker compose --profile sql up -d
docker compose --profile sql down
```

| Profile | Services |
| --- | --- |
| `sql` | MySQL, MariaDB (port 3307), ClickHouse, Trino, Ignite |
| `cache` | Redis, Valkey, DragonflyDB (port 6381), Memcached |
| `nosql` | MongoDB, Neo4j |
| `cassandra` | Cassandra, ScyllaDB (port 9043) |
| `search` | OpenSearch, Elasticsearch (port 9201) |
| `vector` | Qdrant, pgvector, Milvus |
| `storage` | MinIO, SeaweedFS (port 8333) |
| `streaming` | Kafka, Redpanda (port 19092), Pulsar (admin port 8081), Mosquitto |

Set the matching passwords in `.env` before the first start. The mock API and Flight server need no
container:

```shell
uvicorn mock_services.api:app
python -m mock_services.flight_server
```

## Benchmarks

`python -m benchmarks TEST --sizes 1m,10m` runs each measurement three times and saves it in
`data/benchmark/results.duckdb`. The summary shows medians.

| Test | Measures |
|---|---|
| `files` | Spark writing, grouping, joining and sorting Parquet files |
| `postgres` | The PostgreSQL connector with 1, 4 and 8 connections |
| `api` | Fetching API pages with 1 to 128 requests open at once |
| `rest` | The REST connector reading pages with 1, 8 and 32 requests at once, and sending webhooks |
| `backlog` | `kafka_stream` working through waiting events |
| `steady` | Delay from sending to saving, for `--sizes` events a second |
| `report` | Nothing: shows every saved result |

Sizes accept `k`, `m` and `b`. Set `SPARK_MASTER` to choose the number of cores or a cluster. On
Windows, `files`, `backlog` and `steady` need `hadoop.dll`.

For a Mac with 48 GB of memory, follow [docs/mac-benchmark.md](docs/mac-benchmark.md).

To measure on GitHub's servers, run the **Benchmark** workflow from the Actions tab or push a branch
whose name starts with `benchmark/`. The API is a local test server with a 50 ms delay, so it shows
what the client can do, not how fast a real provider answers.

## Credentials

All connections are defined in [`connectors/connections.py`](connectors/connections.py), which
holds setting names and never values. The same variable names are used everywhere:

| Where | Source of values |
| --- | --- |
| Your machine | `.env`, which is git-ignored |
| Your machine, shared by several projects | A file outside the repository, named by `SECRETS_ENV_FILE` in `.env` |
| CI | GitHub Actions Secrets `POSTGRES_PASSWORD` and `REDIS_PASSWORD` |
| Production | A secret manager that sets environment variables |

GitHub Secrets are only available inside GitHub Actions. They cannot be read from your machine, so
they do not replace `.env`. Add them under **Settings > Secrets and variables > Actions**. CI only
uses them for temporary containers, so choose new values, not your real passwords. CI also scans
the Git history for committed credentials.

Agents cannot choose which server to contact: hosts come from the environment, API tools only
accept paths below the configured URL, and file tools cannot leave `FILES_BASE_DIR`. If agents
write the queries, also connect with a database role that has only the permissions they need.

## Tests

```shell
pytest
```

This starts a temporary PostgreSQL server (it needs `initdb` on `PATH`), fakeredis and the mock
servers, and never touches the servers in your `.env`. To test against a service group, start it and
name its services and packages:

```shell
TEST_SERVICES=mongodb,neo4j SPARK_CONNECTORS=mongodb,neo4j pytest tests/test_services.py
```

CI does this for every group. Not covered there: a running Debezium server (the events are written
by hand), the Meltano program (a stand-in prints Singer messages), Hasura, and Apache Ozone.
