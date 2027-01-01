"""Test services.

By default the tests start their own throwaway PostgreSQL cluster and an in-process Redis
substitute, and never touch the servers in your .env. With TEST_USE_SERVICES=1 (used in CI)
they use the servers named by the POSTGRES_* and REDIS_* variables instead.

Set SPARK_WORKSPACE_DIR in the shell to run them on that session manager's Spark session.
"""

import os
import shutil
import socket
import subprocess
import threading

import psycopg
import pytest

from connectors.connections import PostgresConnection
from connectors.spark import get_spark

USE_SERVICES = os.environ.get("TEST_USE_SERVICES") == "1"


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="session", autouse=True)
def environment(tmp_path_factory):
    """Point every connection at test-only locations."""
    with pytest.MonkeyPatch.context() as patch:
        root = tmp_path_factory.mktemp("duck db")  # The space checks path quoting.
        patch.setenv("DUCKDB_PATH", str(root / "bench.duckdb"))
        patch.setenv("DUCKDB_STAGING_DIR", str(root / "staging"))
        patch.setenv("DUCKDB_ALLOW_EXTERNAL_ACCESS", "false")
        patch.setenv("REDIS_KEY_PREFIX", "lakebench-test:")
        patch.setenv("FILES_BASE_DIR", str(root / "files"))
        patch.setenv("DLT_DATA_DIR", str(root / "dlt"))
        patch.setenv("SPARK_MASTER", "local[2]")
        # Setting it, even to "", stops the value in .env from being used.
        patch.setenv("SECRETS_ENV_FILE", "")  # Never use real credentials in tests.
        patch.setenv("SPARK_WORKSPACE_DIR", os.environ.get("SPARK_WORKSPACE_DIR", ""))
        if not USE_SERVICES:
            for name in ("DATABASE", "USER"):
                patch.setenv(f"POSTGRES_{name}", "postgres")
            patch.setenv("POSTGRES_PASSWORD", "pg-test-secret")
            patch.setenv("POSTGRES_SSLMODE", "disable")
            patch.setenv("REDIS_PASSWORD", "")
            patch.setenv("REDIS_USERNAME", "")
            patch.setenv("REDIS_SSL", "false")
            patch.setenv("REDIS_DB", "0")
            for service in ("POSTGRES", "REDIS"):
                patch.setenv(f"{service}_HOST", "127.0.0.1")
                patch.setenv(f"{service}_PORT", str(_free_port()))
            patch.setenv("SPARK_CONNECTORS", "postgres")
        (root / "files").mkdir()
        yield


@pytest.fixture(scope="session")
def postgres(environment, tmp_path_factory):
    """A PostgreSQL server holding public.events with 1000 rows."""
    data_dir = None
    if not USE_SERVICES:
        if not shutil.which("initdb"):
            pytest.skip("initdb is not on PATH; install PostgreSQL or set TEST_USE_SERVICES=1")
        root = tmp_path_factory.mktemp("postgres")
        data_dir = root / "data"
        password_file = root / "password"
        password_file.write_text(os.environ["POSTGRES_PASSWORD"])
        subprocess.run(
            ["initdb", "-D", data_dir, "-U", "postgres", "-A", "scram-sha-256"]
            + [f"--pwfile={password_file}", "-E", "UTF8", "--no-sync"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        options = f"-p {os.environ['POSTGRES_PORT']} -c listen_addresses=127.0.0.1"
        subprocess.run(
            ["pg_ctl", "-D", data_dir, "-l", root / "server.log", "-o", options, "-w", "start"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    try:
        with psycopg.connect(**PostgresConnection.from_env().psycopg_kwargs()) as connection:
            connection.execute("DROP TABLE IF EXISTS events, events_copy, events_cached")
            connection.execute(
                "CREATE TABLE events AS SELECT i AS id, 'user' || i % 10 AS name, "
                "date '2024-01-01' + i % 100 AS day FROM generate_series(1, 1000) AS i"
            )
        yield
    finally:
        if data_dir:
            subprocess.run(
                ["pg_ctl", "-D", data_dir, "-m", "immediate", "stop"],
                check=True,
                stdout=subprocess.DEVNULL,
            )


@pytest.fixture(scope="session")
def redis_server(environment):
    if USE_SERVICES:
        yield
        return
    from fakeredis import TcpFakeServer

    server = TcpFakeServer(("127.0.0.1", int(os.environ["REDIS_PORT"])), server_type="redis")
    server.daemon_threads = True  # Pooled client connections must not block exit.
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield
    server.shutdown()


@pytest.fixture
def spark_files():
    """Skip tests that write files with Spark where Windows lacks the native library."""
    if os.name == "nt" and not shutil.which("hadoop.dll"):
        pytest.skip("Spark needs hadoop.dll on PATH to write files on Windows")


@pytest.fixture(scope="session")
def spark(environment):
    session = get_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
