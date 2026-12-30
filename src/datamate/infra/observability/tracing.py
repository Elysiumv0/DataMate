"""OpenTelemetry OTLP + Waterfall Span Tracer for Production Agent Observability.

Records nested waterfall spans locally into `ExecutionTrace` (for JSONL / evals / UI) AND
mirrors every span live to OpenTelemetry (Arize Phoenix / Jaeger / OTLP HTTP) with automatic
PII scrubbing on attributes. When `OTEL_EXPORTER_OTLP_ENDPOINT` is unset and no custom
TracerProvider is injected, OTel runs safely as a zero-overhead no-op.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any, Iterator

from datamate.core.contracts.response import ExecutionTrace, SpanEvent

_SENSITIVE_KEY_RE = re.compile(
    r"(password|secret|token|api[_-]?key|authorization|phone|sdt|so_dien_thoai|cccd|cmnd|email|luong|salary)",
    re.IGNORECASE,
)
_PHONE_VALUE_RE = re.compile(r"\b(?:0|\+84)[35789]\d{8}\b")

_OTEL_TRACER_PROVIDER: Any = None
_OTEL_INITIALIZED = False


def scrub_span_value(key: str, value: Any) -> Any:
    """Scrub sensitive keys and Vietnamese phone numbers before exporting to OTel / Phoenix."""
    if _SENSITIVE_KEY_RE.search(str(key)):
        return "[REDACTED]"
    if isinstance(value, str):
        return _PHONE_VALUE_RE.sub("[REDACTED_PHONE]", value)[:2000]
    if isinstance(value, (int, float, bool)):
        return value
    if value is None:
        return ""
    return _PHONE_VALUE_RE.sub("[REDACTED_PHONE]", str(value))[:1000]


def configure_otel_tracing(
    *,
    service_name: str = "datamate-agent",
    otlp_endpoint: str | None = None,
    exporter: Any | None = None,
) -> Any | None:
    """Configure OpenTelemetry TracerProvider (OTLP HTTP for Phoenix/Jaeger, or custom exporter for tests)."""
    global _OTEL_TRACER_PROVIDER, _OTEL_INITIALIZED
    endpoint = otlp_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if exporter is None and not endpoint:
        _OTEL_INITIALIZED = True
        return None
    try:
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
    except ImportError:
        _OTEL_INITIALIZED = True
        return None

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        try:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        except ImportError:
            _OTEL_INITIALIZED = True
            return None
        target = endpoint.rstrip("/")
        if not target.endswith("/v1/traces"):
            target = f"{target}/v1/traces"
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=target)))

    _OTEL_TRACER_PROVIDER = provider
    _OTEL_INITIALIZED = True
    return provider


def reset_otel_tracing() -> None:
    """Reset module-level OTel provider (primarily for isolated unit tests)."""
    global _OTEL_TRACER_PROVIDER, _OTEL_INITIALIZED
    _OTEL_TRACER_PROVIDER = None
    _OTEL_INITIALIZED = False


def _get_otel_tracer() -> Any | None:
    global _OTEL_INITIALIZED
    if not _OTEL_INITIALIZED:
        configure_otel_tracing()
    if _OTEL_TRACER_PROVIDER is None:
        return None
    return _OTEL_TRACER_PROVIDER.get_tracer("datamate.agent")


class _SpanHandle:
    def __init__(self, span_id: str, otel_span: Any = None) -> None:
        self.span_id = span_id
        self._otel_span = otel_span
        self.tokens_in: int = 0
        self.tokens_out: int = 0
        self.status: str = "ok"
        self.error_code: str | None = None
        self.attributes: dict[str, Any] = {}

    def record_tokens(self, tokens_in: int, tokens_out: int) -> None:
        self.tokens_in += tokens_in
        self.tokens_out += tokens_out
        if self._otel_span is not None:
            self._otel_span.set_attribute("llm.token_count.prompt", self.tokens_in)
            self._otel_span.set_attribute("llm.token_count.completion", self.tokens_out)
            self._otel_span.set_attribute("llm.token_count.total", self.tokens_in + self.tokens_out)

    def set_error(self, error_code: str) -> None:
        self.status = "error"
        self.error_code = error_code
        if self._otel_span is not None:
            self._otel_span.set_attribute("error", True)
            self._otel_span.set_attribute("error.type", str(error_code))

    def set_attr(self, key: str, value: Any) -> None:
        safe_val = scrub_span_value(key, value)
        self.attributes[key] = safe_val
        if self._otel_span is not None:
            self._otel_span.set_attribute(str(key), safe_val)


class TraceRecorder:
    """Records nested waterfall spans locally AND mirrors them to OpenTelemetry (OTLP / Phoenix)."""

    def __init__(
        self,
        *,
        workspace_id: str,
        question_id: str,
        trace_id: str | None = None,
        role_id: str = "owner",
        user_id: str | None = None,
    ) -> None:
        self.trace_id = trace_id or f"tr_{uuid.uuid4().hex[:16]}"
        self.workspace_id = workspace_id
        self.question_id = question_id
        self.role_id = role_id
        self.user_id = user_id
        self._t0 = time.perf_counter()
        self._span_stack: list[str] = []
        self._spans: list[SpanEvent] = []
        self._policy_violations: list[str] = []

        self._otel_tracer = _get_otel_tracer()
        self._root_cm: Any = None
        self._root_otel_span: Any = None
        if self._otel_tracer is not None:
            self._root_cm = self._otel_tracer.start_as_current_span("datamate.agent.run")
            self._root_otel_span = self._root_cm.__enter__()
            self._root_otel_span.set_attribute("datamate.trace_id", self.trace_id)
            self._root_otel_span.set_attribute("datamate.workspace_id", self.workspace_id)
            self._root_otel_span.set_attribute("datamate.question_id", self.question_id)
            self._root_otel_span.set_attribute("datamate.role_id", self.role_id)
            if self.user_id:
                self._root_otel_span.set_attribute("datamate.user_id", self.user_id)

    @contextlib.contextmanager
    def span(
        self,
        name: str,
        *,
        kind: str = "internal",
        attributes: dict[str, Any] | None = None,
    ) -> Iterator[_SpanHandle]:
        sid = f"sp_{uuid.uuid4().hex[:12]}"
        parent = self._span_stack[-1] if self._span_stack else None
        start_ms = (time.perf_counter() - self._t0) * 1000.0

        otel_cm: Any = None
        otel_span: Any = None
        if self._otel_tracer is not None:
            otel_cm = self._otel_tracer.start_as_current_span(name)
            otel_span = otel_cm.__enter__()
            otel_span.set_attribute("datamate.span_kind", kind)
            otel_span.set_attribute("datamate.workspace_id", self.workspace_id)
            otel_span.set_attribute("datamate.role_id", self.role_id)
            # OpenInference-friendly span kind for Arize Phoenix UI
            oi_kind = {
                "llm": "LLM",
                "tool": "TOOL",
                "sandbox": "TOOL",
                "verifier": "GUARDRAIL",
                "guardrail": "GUARDRAIL",
            }.get(kind, "CHAIN")
            otel_span.set_attribute("openinference.span.kind", oi_kind)

        handle = _SpanHandle(sid, otel_span=otel_span)
        if attributes:
            for k, v in attributes.items():
                handle.set_attr(k, v)
        self._span_stack.append(sid)
        try:
            yield handle
        except Exception as exc:
            handle.set_error(type(exc).__name__)
            if otel_span is not None:
                otel_span.record_exception(exc)
            raise
        finally:
            self._span_stack.pop()
            dur_ms = (time.perf_counter() - self._t0) * 1000.0 - start_ms
            if otel_span is not None:
                otel_span.set_attribute("datamate.duration_ms", round(max(0.0, dur_ms), 3))
            if otel_cm is not None:
                otel_cm.__exit__(None, None, None)
            self._spans.append(
                SpanEvent(
                    span_id=sid,
                    parent_span_id=parent,
                    name=name,
                    kind=kind,
                    start_offset_ms=round(start_ms, 3),
                    duration_ms=round(max(0.0, dur_ms), 3),
                    status=handle.status,
                    error_code=handle.error_code,
                    tokens_in=handle.tokens_in,
                    tokens_out=handle.tokens_out,
                    attributes=handle.attributes,
                )
            )

    def add_policy_violation(self, code: str) -> None:
        if code not in self._policy_violations:
            self._policy_violations.append(code)
            if self._root_otel_span is not None:
                self._root_otel_span.set_attribute("datamate.policy_compliant", False)

    def finalize(self, *, final_succeeded: bool = True) -> ExecutionTrace:
        total_ms = round((time.perf_counter() - self._t0) * 1000.0, 3)
        llm_calls = sum(1 for s in self._spans if s.kind == "llm")
        tool_spans = [s for s in self._spans if s.kind in ("tool", "sandbox")]
        tool_errors = sum(1 for s in tool_spans if s.status == "error")
        tot_in = sum(s.tokens_in for s in self._spans)
        tot_out = sum(s.tokens_out for s in self._spans)
        if self._root_otel_span is not None:
            self._root_otel_span.set_attribute("datamate.total_duration_ms", total_ms)
            self._root_otel_span.set_attribute("datamate.llm_calls", llm_calls)
            self._root_otel_span.set_attribute("datamate.tool_calls", len(tool_spans))
            self._root_otel_span.set_attribute("datamate.tool_errors", tool_errors)
            self._root_otel_span.set_attribute("llm.token_count.prompt", tot_in)
            self._root_otel_span.set_attribute("llm.token_count.completion", tot_out)
            self._root_otel_span.set_attribute("datamate.final_succeeded", final_succeeded)
        if self._root_cm is not None:
            self._root_cm.__exit__(None, None, None)
            self._root_cm = None
            self._root_otel_span = None
        return ExecutionTrace(
            trace_id=self.trace_id,
            workspace_id=self.workspace_id,
            question_id=self.question_id,
            total_duration_ms=total_ms,
            llm_calls=llm_calls,
            tool_calls=len(tool_spans),
            tool_errors=tool_errors,
            recovered_from_error=(tool_errors > 0 and final_succeeded),
            total_tokens_in=tot_in,
            total_tokens_out=tot_out,
            policy_compliant=(len(self._policy_violations) == 0),
            policy_violations=list(self._policy_violations),
            spans=list(self._spans),
        )


def append_trace_jsonl(path: Path, trace: ExecutionTrace) -> None:
    """Append one trace record to an OpenTelemetry/Phoenix-friendly JSONL file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(trace.model_dump(), ensure_ascii=False) + "\n")
