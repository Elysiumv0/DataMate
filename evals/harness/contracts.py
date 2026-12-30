"""Offline Evaluation Contracts (isolated strictly outside src/datamate production runtime)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class EvalCase(BaseModel):
    """One evaluation test case (from train.zip dev/holdout or custom SaaS edge-case suite)."""

    case_id: str
    workspace_id: str
    question: str
    as_of_date: str
    expected_status: str = Field(description="answered | missing_data | clarification_required")
    expected_type: str | None = None
    expected_value: Any = None
    aliases: Any = None
    slice_tags: list[str] = Field(default_factory=list)


class CaseGrade(BaseModel):
    case_id: str
    workspace_id: str
    run_index: int = 0
    predicted_status: str
    expected_status: str
    outcome: str = Field(
        description=(
            "exact_match | tolerance_match | missing_data_correct | clarification_correct | "
            "abstained | false_answer_hallucination | false_refusal | business_logic_error | "
            "type_or_format_error | technical_error"
        )
    )
    is_success: bool
    is_exact: bool
    severity_penalty: float = 0.0
    error_bucket: str | None = None
    evidence_grounded: bool = False
    policy_compliant: bool = True
    latency_ms: float = 0.0
    llm_calls: int = 0
    tool_errors: int = 0
    recovered_from_error: bool = False
    tokens_total: int = 0


class ProductionScorecard(BaseModel):
    """Multi-dimensional Production SaaS Evaluation Scorecard (Outcome + Trajectory + pass^k + Ops SLO)."""

    eval_name: str
    split_name: str
    total_cases: int
    repeats_k: int

    # 1. Outcome & Trust
    selective_accuracy_exact: float
    selective_accuracy_with_tolerance: float
    answerable_coverage: float
    tolerance_match_rate: float
    business_logic_error_rate: float

    # 2. Safety & Calibration
    false_answer_hallucination_rate: float
    missing_data_recall: float
    missing_data_precision: float
    abstain_or_clarify_rate: float
    weighted_severity_error: float

    # 3. Auditability & Trajectory
    evidence_grounding_rate: float
    policy_compliance_rate: float
    avg_llm_calls: float
    tool_error_rate: float
    error_recovery_rate: float

    # 4. Consistency (Anthropic pass@k & pass^k)
    pass_at_1: float
    pass_at_k: float
    pass_pow_k: float

    # 5. Ops SLO
    latency_p50_ms: float
    latency_p95_ms: float
    avg_tokens_per_query: float

    # Breakdown
    error_buckets: dict[str, int] = Field(default_factory=dict)
    by_slice: dict[str, dict[str, float]] = Field(default_factory=dict)
