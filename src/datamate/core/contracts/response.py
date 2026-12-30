"""Production SaaS AgentResponse and Waterfall ExecutionTrace contracts."""

from __future__ import annotations

from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field


class ResponseStatus(str, Enum):
    ANSWERED = "answered"
    MISSING_DATA = "missing_data"
    CLARIFICATION_REQUIRED = "clarification_required"
    ABSTAINED = "abstained"
    TECHNICAL_ERROR = "technical_error"


class TypedAnswer(BaseModel):
    value_type: str = Field(description="number | percent | string | date | boolean | list | table")
    value: Any
    unit: str | None = None
    formatted: str | None = None


class PeriodWindow(BaseModel):
    start_date: str | None = None
    end_date: str | None = None
    as_of_date: str | None = None
    label: str | None = None


class FreshnessInfo(BaseModel):
    workspace_date_min: str | None = None
    workspace_date_max: str | None = None
    partial_period_warning: bool = False


class EvidencePayload(BaseModel):
    engine: str = Field(description="duckdb_sql | python_sandbox | trusted_asset")
    code: str
    tables_used: list[str] = Field(default_factory=list)
    row_count_scanned: int | None = None
    dedup_view_used: bool = False
    lineage_id: str | None = None


class ClarificationRequest(BaseModel):
    reason: str
    options: list[str] = Field(default_factory=list)
    clarification_id: str | None = None
    allowed_scopes: list[str] = Field(default_factory=list)


class MissingDataDetail(BaseModel):
    reason: str
    missing_fields: list[str] = Field(default_factory=list)
    guardrail_code: str | None = None


class VersionStamp(BaseModel):
    parser_version: str = "de-v0.2.1"
    semantic_model_version: str = "mdl-v0.1"
    profile_version: str = "wp-v1"
    prompt_version: str = "agent-v0.9"
    model_id: str = "qwen/qwen4-35b-a3b"
    role_id: str = "owner"
    rbac_policy_version: str = "rbac-v0"


class MetricClaim(BaseModel):
    label: str
    value: float | int
    unit: str | None = None


class HypothesisResult(BaseModel):
    id: str
    statement: str
    verdict: Literal["confirmed", "refuted", "inconclusive"] = "inconclusive"
    evidence_ids: list[str] = Field(default_factory=list)


class AnalyticalFinding(BaseModel):
    title: str
    detail: str
    impact: Literal["positive", "negative", "neutral", "risk"] = "neutral"
    metrics: list[MetricClaim] = Field(default_factory=list)
    evidence_ids: list[str] = Field(default_factory=list)


class ChartSpec(BaseModel):
    chart_type: Literal["bar", "line", "waterfall", "scatter", "pie"]
    title: str
    x_key: str
    y_key: str
    data: list[dict[str, Any]] = Field(default_factory=list)
    evidence_id: str


class ActionRecommendation(BaseModel):
    priority: Literal["high", "medium", "low"] = "medium"
    action: str
    rationale: str = ""
    linked_findings: list[int] = Field(default_factory=list)


class AnalyticalReport(BaseModel):
    """Structured, evidence-grounded diagnostic/audit/forecast report for open-ended questions."""

    executive_summary: str
    hypotheses: list[HypothesisResult] = Field(default_factory=list)
    findings: list[AnalyticalFinding] = Field(default_factory=list)
    charts: list[ChartSpec] = Field(default_factory=list)
    recommendations: list[ActionRecommendation] = Field(default_factory=list)
    data_limitations: list[str] = Field(default_factory=list)


class EvidenceItem(BaseModel):
    """Individual executed SQL or CodeAct step stored in the Agent's evidence trail (`ev_1`, `ev_2`, ...)."""

    evidence_id: str
    engine: str = Field(description="duckdb_sql | python_sandbox")
    code: str
    tables_used: list[str] = Field(default_factory=list)
    columns: list[str] = Field(default_factory=list)
    row_count: int | None = None
    observed_numbers: list[float] = Field(default_factory=list)


class AgentResponse(BaseModel):
    """Production SaaS response contract (supports both fast factoid `answer` and deep grounded `analysis`)."""

    trace_id: str
    workspace_id: str
    snapshot_id: str
    status: ResponseStatus
    conversation_id: str | None = None
    turn_id: str | None = None
    answer: TypedAnswer | None = None
    analysis: AnalyticalReport | None = None
    period: PeriodWindow | None = None
    freshness: FreshnessInfo | None = None
    applied_rules: list[str] = Field(default_factory=list)
    evidence: EvidencePayload | None = None
    evidence_trail: list[EvidenceItem] = Field(default_factory=list)
    clarification: ClarificationRequest | None = None
    missing_data_detail: MissingDataDetail | None = None
    abstain_reason: str | None = Field(
        default=None,
        description="Polite human-readable refusal/abstention explanation (e.g. out-of-scope query)",
    )
    error_code: str | None = None
    versions: VersionStamp = Field(default_factory=VersionStamp)


class SpanEvent(BaseModel):
    span_id: str
    parent_span_id: str | None = None
    name: str
    kind: str = Field(default="internal", description="triage | llm | tool | sandbox | verifier | internal")
    start_offset_ms: float
    duration_ms: float
    status: str = Field(default="ok", description="ok | error")
    error_code: str | None = None
    tokens_in: int = 0
    tokens_out: int = 0
    attributes: dict[str, Any] = Field(default_factory=dict)


class ExecutionTrace(BaseModel):
    trace_id: str
    workspace_id: str
    question_id: str
    total_duration_ms: float
    llm_calls: int = 0
    tool_calls: int = 0
    tool_errors: int = 0
    recovered_from_error: bool = False
    total_tokens_in: int = 0
    total_tokens_out: int = 0
    policy_compliant: bool = True
    policy_violations: list[str] = Field(default_factory=list)
    spans: list[SpanEvent] = Field(default_factory=list)
