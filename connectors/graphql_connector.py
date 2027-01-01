"""GraphQL connector with cursor-based pagination."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import httpx
from pydantic import Field, field_validator

from connectors.base import ConnectorResult, connector_tool, success
from connectors.connections import GraphQLConnection
from connectors.http import auth_headers, dig, send
from connectors.spark import DocumentOutput, rows_result

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class GraphQLReadInput(DocumentOutput):
    """Run a query."""

    query: str = Field(
        min_length=1,
        description="GraphQL query. To paginate, it must accept the cursor variable and select "
        "pageInfo { hasNextPage endCursor }.",
    )
    variables: dict[str, Any] = Field(default_factory=dict, description="Query variables.")
    records_path: str = Field(
        min_length=1,
        description="Field below data that holds the records: a list, or a connection with "
        "edges or nodes, e.g. viewer.orders.",
    )
    cursor_variable: str = Field("after", description="Variable that receives the next cursor.")
    max_pages: int = Field(1000, ge=1, le=100_000, description="Stop after this many requests.")

    @field_validator("query")
    @classmethod
    def _read_only(cls, query: str) -> str:
        without_text = re.sub(r'"""[\s\S]*?"""|"(?:\\.|[^"\\\n])*"|#[^\n]*', "", query)
        if re.search(r"\b(mutation|subscription)\b\s*\w*\s*[({@]", without_text):
            raise ValueError("only queries are allowed, not mutations or subscriptions")
        return query


def _execute(client: httpx.Client, query: str, variables: dict[str, Any]) -> dict[str, Any]:
    url = GraphQLConnection.from_env().url
    body = send(client, "POST", url, json={"query": query, "variables": variables}).json()
    if body.get("errors"):
        messages = [error.get("message", str(error)) for error in body["errors"]]
        raise RuntimeError("GraphQL errors: " + "; ".join(messages))
    return body["data"]


def _client() -> httpx.Client:
    settings = GraphQLConnection.from_env()
    return httpx.Client(headers=auth_headers(settings.secret("token")), timeout=settings.timeout)


@connector_tool("graphql_health_check")
def health_check() -> ConnectorResult:
    """Check that the GraphQL endpoint answers queries."""
    with _client() as client:
        return success(query_type=_execute(client, "{ __typename }", {})["__typename"])


@connector_tool("graphql_read", GraphQLReadInput)
def graphql_read(
    params: GraphQLReadInput | dict[str, Any], *, spark: SparkSession | None = None
) -> ConnectorResult:
    """Run a GraphQL query and load its records into Spark, following cursor pagination.

    Use `explode` and `flatten` to turn nested fields into table rows.
    `metadata.truncated` is true if `max_pages` stopped the read early.
    """
    variables = dict(params.variables)
    rows: list[dict[str, Any]] = []
    pages, more = 0, True
    with _client() as client:
        while more and pages < params.max_pages:
            found = dig(_execute(client, params.query, variables), params.records_path)
            pages += 1
            more = False
            if isinstance(found, dict):
                info = found.get("pageInfo") or {}
                more = bool(info.get("hasNextPage"))
                if more and info.get("endCursor") in (None, variables.get(params.cursor_variable)):
                    raise RuntimeError("Pagination did not advance: select pageInfo.endCursor")
                variables[params.cursor_variable] = info.get("endCursor")
                if "edges" in found:
                    found = [edge["node"] for edge in found["edges"]]
                else:
                    found = found.get("nodes")
            if not isinstance(found, list):
                raise ValueError(f"No list, edges or nodes at {params.records_path!r}")
            rows += found
    return rows_result(rows, params, spark, pages=pages, truncated=more)
