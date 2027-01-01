"""Neo4j connector, using the official Spark connector."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pydantic import Field, model_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import Neo4jConnection
from connectors.spark import (
    DataFrameOutput,
    ViewSource,
    get_spark,
    publish,
    require_package,
    resolve_source,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_FORMAT = "org.neo4j.spark.DataSource"
_NAME = r"^[A-Za-z_]\w*$"


class Neo4jReadInput(DataFrameOutput):
    """Read nodes or the result of a query. Provide exactly one of ``label`` or ``query``."""

    label: str | None = Field(None, pattern=_NAME, description="Read all nodes with this label.")
    query: str | None = Field(
        None,
        description="Cypher query that returns named values, e.g. MATCH (a:Person)-[r:KNOWS]->"
        "(b:Person) RETURN a.name AS source, b.name AS target. Do not end it with LIMIT.",
    )

    @model_validator(mode="after")
    def _one_source(self) -> Neo4jReadInput:
        if (self.label is None) == (self.query is None):
            raise ValueError("provide exactly one of 'label' or 'query'")
        return self


class Neo4jWriteInput(ViewSource):
    """Write nodes, or relationships between existing nodes."""

    label: str | None = Field(None, pattern=_NAME, description="To write nodes: their label.")
    key_column: str | None = Field(
        None, pattern=_NAME, description="To write nodes: column that identifies a node."
    )
    relationship: str | None = Field(
        None, pattern=_NAME, description="To write relationships: their type, e.g. KNOWS."
    )
    source_label: str | None = Field(None, pattern=_NAME, description="Label of start nodes.")
    source_key: str | None = Field(
        None,
        pattern=r"^\w+:\w+$",
        description="How rows find start nodes, as column:property, e.g. from_id:id.",
    )
    target_label: str | None = Field(None, pattern=_NAME, description="Label of end nodes.")
    target_key: str | None = Field(
        None, pattern=r"^\w+:\w+$", description="How rows find end nodes, as column:property."
    )

    @model_validator(mode="after")
    def _one_kind(self) -> Neo4jWriteInput:
        node = (self.label, self.key_column)
        edge = (
            self.relationship,
            self.source_label,
            self.source_key,
            self.target_label,
            self.target_key,
        )
        if not (all(node) and not any(edge)) and not (all(edge) and not any(node)):
            raise ValueError(
                "set label and key_column to write nodes, or relationship, source_label, "
                "source_key, target_label and target_key to write relationships"
            )
        return self


def _options() -> dict[str, str]:
    settings = Neo4jConnection.from_env()
    return {
        "url": settings.uri,
        "database": settings.database,
        "authentication.type": "basic",
        "authentication.basic.username": settings.user,
        "authentication.basic.password": settings.secret(),
    }


@connector_tool("neo4j_health_check")
def health_check() -> ConnectorResult:
    """Check that Neo4j is reachable, and list its node labels. Does not start Spark."""
    import neo4j

    settings = Neo4jConnection.from_env()
    auth = (settings.user, settings.secret())
    with neo4j.GraphDatabase.driver(settings.uri, auth=auth, connection_timeout=10) as driver:
        records, summary, _ = driver.execute_query(
            "CALL db.labels() YIELD label RETURN label ORDER BY label",
            database_=settings.database,
        )
        return success(
            server_version=summary.server.agent, labels=[record["label"] for record in records]
        )


@connector_tool("neo4j_read", Neo4jReadInput)
def neo4j_read(
    params: Neo4jReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Read Neo4j nodes, or the result of a Cypher query, into a Spark DataFrame.

    Use `query` to turn relationships into a table of source and target columns. Queries run
    in read-only mode.
    """
    spark = spark or get_spark()
    require_package(spark, "neo4j")
    reader = spark.read.format(_FORMAT).options(**_options()).option("access.mode", "read")
    if params.label:
        reader = reader.option("labels", params.label)
    else:
        reader = reader.option("query", params.query)
    df = reader.load()
    return success(row_count=df.count(), spark_df=df, **publish(df, params))


@connector_tool("neo4j_write", Neo4jWriteInput)
def neo4j_write(
    params: Neo4jWriteInput | dict[str, Any], *, df: DataFrame | None = None
) -> ConnectorResult:
    """Create or update Neo4j nodes or relationships from the rows of a Spark temp view.

    Write the nodes first: relationships are only created between nodes that already exist.
    Existing items are updated rather than duplicated, so a failed write is safe to repeat.
    """
    df = resolve_source(params.source_view, df)
    require_package(df.sparkSession, "neo4j")
    if params.label:
        options = {"labels": params.label, "node.keys": params.key_column}
    else:
        # A single partition avoids deadlocks between transactions that lock the same nodes.
        df = df.coalesce(1)
        options = {
            "relationship": params.relationship,
            "relationship.save.strategy": "keys",
            "relationship.source.labels": f":{params.source_label}",
            "relationship.source.save.mode": "Match",
            "relationship.source.node.keys": params.source_key,
            "relationship.target.labels": f":{params.target_label}",
            "relationship.target.save.mode": "Match",
            "relationship.target.node.keys": params.target_key,
        }
    row_count = df.count()
    # For Neo4j, "overwrite" means MERGE: it updates matching items and deletes nothing.
    df.write.format(_FORMAT).options(**_options(), **options).mode("overwrite").save()
    return success(row_count=row_count)
