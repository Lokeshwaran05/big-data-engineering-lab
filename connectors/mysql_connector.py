"""MySQL and MariaDB connector: PySpark JDBC reads and writes, and the binlog position."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import MySQLConnection
from connectors.jdbc import JdbcReadInput, JdbcWriteInput, jdbc_read, jdbc_source, jdbc_write
from connectors.spark import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def _binlog_position(cursor) -> dict[str, Any] | None:
    import pymysql

    # MySQL 8.4 renamed the statement; MariaDB and older MySQL use the original name.
    for statement in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
        try:
            cursor.execute(statement)
        except pymysql.MySQLError:
            continue  # Not supported by this server, or the user lacks REPLICATION CLIENT.
        row = cursor.fetchone()
        return {"file": row[0], "position": row[1]} if row else None
    return None


@connector_tool("mysql_health_check")
def health_check() -> ConnectorResult:
    """Check that MySQL or MariaDB is reachable. Does not start Spark.

    `metadata.binlog` is the current binary log file and position, usable as a watermark
    for change data capture. It is null if the log is off or the user may not read it.
    """
    import pymysql

    settings = MySQLConnection.from_env()
    connection = pymysql.connect(
        host=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.secret(),
        database=settings.database,
        connect_timeout=10,
    )
    with connection, connection.cursor() as cursor:
        cursor.execute("SELECT version()")
        version = cursor.fetchone()[0]
        return success(server_version=version, binlog=_binlog_position(cursor))


@connector_tool("mysql_read", JdbcReadInput)
def mysql_read(
    params: JdbcReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read a MySQL or MariaDB table or query result into a Spark DataFrame.

    Use `query` to make the database filter, join or aggregate before any data moves, and the
    four partitioning fields to read large results in parallel. To read only new rows, filter
    on an increasing id or timestamp in `query`.
    """
    options = MySQLConnection.from_env().jdbc_options()
    return jdbc_read("mysql", params, options, spark or get_spark())


@connector_tool("mysql_write", JdbcWriteInput)
def mysql_write(
    params: JdbcWriteInput | dict[str, Any],
    *,
    df: DataFrame | None = None,
    spark: SparkSession | None = None,
) -> ConnectorResult:
    """Write rows from a Spark temp view or Parquet path to a MySQL or MariaDB table.

    The table is created if it does not exist. Mode `overwrite` permanently removes the
    existing rows but keeps the table definition. A failed write can leave some rows behind.
    """
    df = jdbc_source(params, df, spark or get_spark())
    return jdbc_write("mysql", params, MySQLConnection.from_env().jdbc_options(), df, params.mode)
