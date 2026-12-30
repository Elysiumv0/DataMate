"""Structured JSON logging with trace propagation and PII/raw-data scrubbing."""

from __future__ import annotations

import contextlib
import logging
import re
import sys
import uuid
from typing import Any, Iterator

import structlog

_SENSITIVE_KEY_PATTERNS = re.compile(
    r"(password|secret|token|api_key|raw_row|cell_value|sample_values|phone|sdt|cccd|email|address|dia_chi)",
    re.IGNORECASE,
)


def _scrub_sensitive_fields(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    """Never allow tenant PII or raw spreadsheet cell payloads into centralized logs."""
    cleaned: dict[str, Any] = {}
    for key, val in event_dict.items():
        if _SENSITIVE_KEY_PATTERNS.search(str(key)):
            cleaned[key] = "[REDACTED]"
        else:
            cleaned[key] = val
    return cleaned


def configure_logging(json_output: bool = True, level: str = "INFO") -> None:
    """Configure structlog for machine-parseable production logs."""
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stderr,
        level=getattr(logging, level.upper(), logging.INFO),
        force=True,
    )
    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _scrub_sensitive_fields,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]
    if json_output:
        processors.append(structlog.processors.JSONRenderer())
    else:
        processors.append(structlog.dev.ConsoleRenderer())

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=False,
    )


def get_logger(name: str = "datamate") -> structlog.stdlib.BoundLogger:
    return structlog.get_logger(name)


@contextlib.contextmanager
def bind_trace_context(
    *,
    workspace_id: str,
    trace_id: str | None = None,
    snapshot_id: str | None = None,
    job_id: str | None = None,
) -> Iterator[str]:
    """Bind tenant & trace correlation IDs across an ingest or query execution."""
    tid = trace_id or uuid.uuid4().hex
    payload: dict[str, Any] = {"trace_id": tid, "workspace_id": workspace_id}
    if snapshot_id:
        payload["snapshot_id"] = snapshot_id
    if job_id:
        payload["job_id"] = job_id
    structlog.contextvars.bind_contextvars(**payload)
    try:
        yield tid
    finally:
        structlog.contextvars.unbind_contextvars(*payload.keys())
