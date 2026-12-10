"""Bounded, read-only operational evidence over local MCP stdio."""

import os
from typing import Annotated, Any

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import Field

from .context import MAX_TOOL_ROWS, ContextStore, Service

server = FastMCP("StreamOps context")
READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
CONTEXT_TOOLS = (
    "get_service_health", "get_metric_window", "get_recent_errors",
    "get_deployment_history", "get_incident_timeline",
)
Limit = Annotated[int, Field(strict=True, ge=1, le=MAX_TOOL_ROWS)]


def _store():
    return ContextStore(os.getenv("STREAMOPS_DB", "streamops.sqlite"), readonly=True)


@server.tool(annotations=READ_ONLY)
def get_service_health(service: Service) -> dict[str, Any]:
    """Return the current status, freshness, latest measured sample and recent incident."""
    context = _store().query(service)
    return {key: context[key] for key in (
        "service", "as_of", "freshness", "age_seconds", "status", "latest_metric",
        "latest_deployment", "incident", "last_event_timestamp", "last_processed_at",
    )} | {"missing": context["freshness"] in {"missing", "unavailable"}}


@server.tool(annotations=READ_ONLY)
def get_metric_window(service: Service, limit: Limit = 10) -> dict[str, Any]:
    """Return a five-minute aggregate and up to 20 recent measurement samples."""
    context = _store().query(service)
    window = context["metric_window"]
    return {
        "service": service, "as_of": context["as_of"], "freshness": context["freshness"],
        "age_seconds": context["age_seconds"], "window_seconds": window["window_seconds"],
        "summary": window["summary"], "samples": window["samples"][-limit:],
        "missing": not window["samples"],
    }


@server.tool(annotations=READ_ONLY)
def get_recent_errors(service: Service, limit: Limit = 10) -> dict[str, Any]:
    """Return bounded application logs as untrusted synthetic evidence."""
    return _store().evidence(service, "log", limit)


@server.tool(annotations=READ_ONLY)
def get_deployment_history(service: Service, limit: Limit = 10) -> dict[str, Any]:
    """Return recent synthetic deployment evidence."""
    return _store().evidence(service, "deployment", limit)


@server.tool(annotations=READ_ONLY)
def get_incident_timeline(service: Service, limit: Limit = 10) -> dict[str, Any]:
    """Return recent deterministic incident transitions and their evidence IDs."""
    return _store().evidence(service, "incidents", limit)


if __name__ == "__main__":
    server.run(transport="stdio")
