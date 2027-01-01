"""The contract shared by all connectors: ``ConnectorResult`` and the agent tool registry."""

from __future__ import annotations

import functools
import inspect
import logging
import time
from collections.abc import Callable, Collection
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from connectors.connections import redact

logger = logging.getLogger(__name__)

_MAX_ERROR_CHARS = 1000


class Status(StrEnum):
    SUCCESS = "success"
    ERROR = "error"


class ConnectorResult(BaseModel):
    """What every connector function returns, whether it succeeds or fails.

    ``spark_df`` is only useful inside the Python process. It is left out of
    ``model_dump()`` and ``model_dump_json()``, so those are safe to send to an LLM.
    On failure, ``metadata`` holds ``error_type`` and ``error``.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    status: Status
    row_count: int | None = Field(None, description="Rows or items affected; None if not counted.")
    execution_time_sec: float = Field(0.0, ge=0)
    spark_df: Any | None = Field(None, exclude=True, repr=False)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.status is Status.SUCCESS


class ToolInput(BaseModel):
    """Base for tool input schemas. Unknown arguments are rejected, not ignored."""

    model_config = ConfigDict(extra="forbid")


class NoInput(ToolInput):
    """For tools that take no arguments."""


@dataclass(frozen=True)
class ConnectorTool:
    name: str
    description: str
    input_model: type[ToolInput]
    function: Callable[..., ConnectorResult]
    connector: str


TOOL_REGISTRY: dict[str, ConnectorTool] = {}


def success(
    row_count: int | None = None, spark_df: Any | None = None, **metadata: Any
) -> ConnectorResult:
    return ConnectorResult(
        status=Status.SUCCESS, row_count=row_count, spark_df=spark_df, metadata=metadata
    )


def _failure(exc: Exception) -> ConnectorResult:
    # Spark appends the JVM stack trace to messages; keep the reason and the root cause only.
    full = str(exc)
    message = full.split("JVM stacktrace:")[0].strip()[:_MAX_ERROR_CHARS]
    causes = [line.strip() for line in full.splitlines() if line.startswith("Caused by:")]
    if causes and causes[-1] not in message:
        message = f"{message}\n{causes[-1][:_MAX_ERROR_CHARS]}"
    if "NativeIO$Windows" in full:
        message = (
            "Spark cannot write or list files because hadoop.dll is missing. Put the hadoop.dll "
            "for your Hadoop version in %HADOOP_HOME%\\bin, next to winutils.exe."
        )
    if isinstance(exc, ModuleNotFoundError):
        message += ". Install the optional clients with: uv pip install -e '.[all]'"
    return ConnectorResult(
        status=Status.ERROR,
        metadata={"error_type": type(exc).__name__, "error": redact(message)},
    )


def connector_tool(name: str, input_model: type[ToolInput] = NoInput):
    """Register a function as an agent tool and enforce the result contract.

    The wrapped function accepts its input model, an equivalent dict, or nothing.
    Validation and runtime errors are returned as an error result instead of raised,
    so an agent can read the reason and correct itself. The docstring becomes the
    tool description.
    """

    def decorate(function: Callable[..., ConnectorResult]) -> Callable[..., ConnectorResult]:
        takes_params = input_model is not NoInput

        @functools.wraps(function)
        def wrapper(
            params: ToolInput | dict[str, Any] | None = None, **runtime: Any
        ) -> ConnectorResult:
            start = time.perf_counter()
            try:
                if not isinstance(params, input_model):
                    params = input_model.model_validate(params or {})
                result = function(params, **runtime) if takes_params else function(**runtime)
            except Exception as exc:  # noqa: BLE001 - this is the tool boundary
                result = _failure(exc)
                logger.warning("%s failed: %s", name, result.metadata["error"])
            result.execution_time_sec = round(time.perf_counter() - start, 6)
            result.metadata["tool"] = name
            return result

        TOOL_REGISTRY[name] = ConnectorTool(
            name=name,
            description=inspect.getdoc(function) or name,
            input_model=input_model,
            function=wrapper,
            connector=function.__module__.rsplit(".", 1)[-1].removesuffix("_connector"),
        )
        return wrapper

    return decorate


def tool_definitions(connectors: Collection[str] | None = None) -> list[dict[str, Any]]:
    """Return each tool's ``name``, ``description`` and JSON ``input_schema``.

    Pass the connectors the agent needs, e.g. ``["postgres", "kafka"]``. Models choose tools
    less reliably, and cost more, when given dozens they will not use.
    """
    available = {tool.connector for tool in TOOL_REGISTRY.values()}
    unknown = sorted(set(connectors or ()) - available)
    if unknown:
        raise ValueError(f"Unknown connectors {unknown}. Choose from {sorted(available)}")
    return [
        {
            "name": tool.name,
            "description": tool.description,
            "input_schema": tool.input_model.model_json_schema(),
        }
        for tool in TOOL_REGISTRY.values()
        if connectors is None or tool.connector in connectors
    ]


def invoke_tool(name: str, arguments: dict[str, Any] | None = None) -> ConnectorResult:
    """Run a registered tool from an agent's tool call."""
    tool = TOOL_REGISTRY.get(name)
    if tool is None:
        return _failure(ValueError(f"Unknown tool {name!r}. Available: {sorted(TOOL_REGISTRY)}"))
    return tool.function(arguments)
