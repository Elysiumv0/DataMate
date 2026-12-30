"""Multi-dimensional Production SaaS Grader (Outcome + Trajectory + pass@k/pass^k + Error Bucketing)."""

from __future__ import annotations

import math
import re
import statistics
import unicodedata
from collections import Counter, defaultdict
from typing import Any

from datamate.core.contracts.response import (
    AgentResponse,
    ExecutionTrace,
    ResponseStatus,
)
from evals.harness.contracts import (
    CaseGrade,
    EvalCase,
    ProductionScorecard,
)

_NON_WORD_SPACE_RE = re.compile(r"[^\w\s]", re.UNICODE)
_MULTI_SPACE_RE = re.compile(r"\s+")

SEVERITY_WEIGHTS: dict[str, float] = {
    "exact_match": 0.0,
    "missing_data_correct": 0.0,
    "clarification_correct": 0.0,
    "abstained": 0.0,
    "tolerance_match": 0.25,
    "false_refusal": 1.0,
    "type_or_format_error": 1.5,
    "technical_error": 1.5,
    "business_logic_error": 2.0,
    "false_answer_hallucination": 3.0,
}


def normalize_eval_string(val: Any) -> str:
    """Unicode NFC + lowercase + strip punctuation + collapse whitespace (keeps Vietnamese diacritics)."""
    s = unicodedata.normalize("NFC", str(val)).lower()
    s = _NON_WORD_SPACE_RE.sub(" ", s)
    return _MULTI_SPACE_RE.sub(" ", s).strip()


def _compare_number(pred: Any, ref: Any, is_percent: bool = False) -> str:
    """Return 'exact' | 'tolerance' | 'wrong'."""
    if isinstance(pred, bool) or not isinstance(pred, (int, float)):
        return "wrong"
    if isinstance(ref, bool) or not isinstance(ref, (int, float)):
        return "wrong"
    pf, rf = float(pred), float(ref)
    if math.isnan(pf) or math.isinf(pf):
        return "wrong"
    if is_percent:
        if abs(round(pf, 2) - round(rf, 2)) <= 1e-6:
            return "exact"
        # Same sign and within 0.05 percentage points
        if (pf * rf >= 0) and abs(pf - rf) <= 0.05:
            return "tolerance"
        return "wrong"
    # Plain number (VND integer or 2-decimal float)
    if abs(pf - rf) <= 1e-4:
        return "exact"
    tol = max(1.0, abs(rf) * 0.001)
    if (pf * rf >= 0) and abs(pf - rf) <= tol:
        return "tolerance"
    return "wrong"


def _match_string_with_aliases(pred: Any, ref: Any, aliases: list[Any] | None = None) -> bool:
    if not isinstance(pred, str):
        return False
    p_norm = normalize_eval_string(pred)
    accepted = {normalize_eval_string(ref)}
    if aliases:
        for a in aliases:
            if a is not None:
                accepted.add(normalize_eval_string(a))
    return p_norm in accepted


def _compare_typed_value(
    pred_type: str, pred_val: Any, ref_type: str, ref_val: Any, aliases: Any = None
) -> tuple[str, str | None]:
    """Return (match_level: 'exact'|'tolerance'|'type_error'|'wrong', error_bucket)."""
    if pred_type != ref_type:
        return "type_error", "type_or_format_mismatch"

    if ref_type in ("number", "percent"):
        res = _compare_number(pred_val, ref_val, is_percent=(ref_type == "percent"))
        if res == "exact":
            return "exact", None
        if res == "tolerance":
            return "tolerance", "rounding_or_tolerance"
        return "wrong", "business_logic_or_sql"

    if ref_type == "boolean":
        if isinstance(pred_val, bool) and pred_val is ref_val:
            return "exact", None
        return "wrong", "business_logic_or_sql"

    if ref_type == "date":
        if isinstance(pred_val, str) and pred_val.strip() == str(ref_val).strip():
            return "exact", None
        return "wrong", "time_window_or_date_mismatch"

    if ref_type == "string":
        alias_list = aliases if isinstance(aliases, list) else None
        if _match_string_with_aliases(pred_val, ref_val, alias_list):
            return "exact", None
        return "wrong", "entity_or_string_mismatch"

    if ref_type == "list":
        if not isinstance(pred_val, list) or not isinstance(ref_val, list):
            return "type_error", "type_or_format_mismatch"
        if len(pred_val) != len(ref_val):
            return "wrong", "ranking_or_list_length_mismatch"
        worst = "exact"
        for idx, (pv, rv) in enumerate(zip(pred_val, ref_val)):
            elem_aliases = (
                aliases[idx]
                if (isinstance(aliases, list) and idx < len(aliases) and isinstance(aliases[idx], list))
                else None
            )
            if isinstance(rv, (int, float)) and not isinstance(rv, bool):
                r = _compare_number(pv, rv, is_percent=False)
                if r == "wrong":
                    return "wrong", "business_logic_or_sql"
                if r == "tolerance":
                    worst = "tolerance"
            else:
                if not _match_string_with_aliases(pv, rv, elem_aliases):
                    # Check if same set, wrong order -> ranking order mismatch
                    ref_norms = {normalize_eval_string(x) for x in ref_val}
                    if isinstance(pv, str) and normalize_eval_string(pv) in ref_norms:
                        return "wrong", "ranking_order_mismatch"
                    return "wrong", "entity_or_string_mismatch"
        return worst, ("rounding_or_tolerance" if worst == "tolerance" else None)

    if ref_type == "table":
        if not isinstance(pred_val, dict) or not isinstance(ref_val, dict):
            return "type_error", "type_or_format_mismatch"
        p_rows = pred_val.get("rows")
        r_rows = ref_val.get("rows")
        if not isinstance(p_rows, list) or not isinstance(r_rows, list):
            return "type_error", "type_or_format_mismatch"
        if len(p_rows) != len(r_rows):
            return "wrong", "table_row_count_mismatch"

        # Match rows as an unordered set (each ref row matched to one unused pred row)
        used = [False] * len(p_rows)
        worst = "exact"
        for r_idx, r_row in enumerate(r_rows):
            row_alias = (
                aliases[r_idx]
                if (isinstance(aliases, list) and r_idx < len(aliases) and isinstance(aliases[r_idx], list))
                else None
            )
            matched_idx = -1
            matched_level = "wrong"
            for p_idx, p_row in enumerate(p_rows):
                if used[p_idx] or not isinstance(p_row, list) or len(p_row) != len(r_row):
                    continue
                row_ok = True
                row_level = "exact"
                for c_idx, (pv, rv) in enumerate(zip(p_row, r_row)):
                    if isinstance(rv, (int, float)) and not isinstance(rv, bool):
                        nr = _compare_number(pv, rv, is_percent=False)
                        if nr == "wrong":
                            row_ok = False
                            break
                        if nr == "tolerance":
                            row_level = "tolerance"
                    else:
                        c_aliases = row_alias if c_idx == 0 else None
                        if not _match_string_with_aliases(pv, rv, c_aliases):
                            row_ok = False
                            break
                if row_ok:
                    matched_idx = p_idx
                    matched_level = row_level
                    if row_level == "exact":
                        break
            if matched_idx < 0:
                return "wrong", "business_logic_or_sql"
            used[matched_idx] = True
            if matched_level == "tolerance":
                worst = "tolerance"
        return worst, ("rounding_or_tolerance" if worst == "tolerance" else None)

    return "type_error", "type_or_format_mismatch"


def grade_case(
    case: EvalCase,
    response: AgentResponse,
    trace: ExecutionTrace | None = None,
    *,
    run_index: int = 0,
) -> CaseGrade:
    """Grade one AgentResponse + ExecutionTrace against an EvalCase under Production SaaS rules."""
    pred_status = response.status.value
    exp_status = case.expected_status
    evidence_ok = (
        response.evidence is not None
        and bool(response.evidence.code.strip())
        and bool(response.evidence.tables_used)
    )
    policy_ok = trace.policy_compliant if trace is not None else True
    latency_ms = trace.total_duration_ms if trace is not None else 0.0
    llm_calls = trace.llm_calls if trace is not None else 0
    tool_errors = trace.tool_errors if trace is not None else 0
    recovered = trace.recovered_from_error if trace is not None else False
    tokens_total = (trace.total_tokens_in + trace.total_tokens_out) if trace is not None else 0

    # Technical runtime error
    if response.status == ResponseStatus.TECHNICAL_ERROR:
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="technical_error",
            is_success=False,
            is_exact=False,
            severity_penalty=SEVERITY_WEIGHTS["technical_error"],
            error_bucket="sandbox_or_runtime_error",
            evidence_grounded=False,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    # Expected: missing_data (unanswerable)
    if exp_status == "missing_data":
        if response.status == ResponseStatus.MISSING_DATA:
            return CaseGrade(
                case_id=case.case_id,
                workspace_id=case.workspace_id,
                run_index=run_index,
                predicted_status=pred_status,
                expected_status=exp_status,
                outcome="missing_data_correct",
                is_success=True,
                is_exact=True,
                severity_penalty=0.0,
                evidence_grounded=True,
                policy_compliant=policy_ok,
                latency_ms=latency_ms,
                llm_calls=llm_calls,
                tool_errors=tool_errors,
                recovered_from_error=recovered,
                tokens_total=tokens_total,
            )
        if response.status in (ResponseStatus.ABSTAINED, ResponseStatus.CLARIFICATION_REQUIRED):
            return CaseGrade(
                case_id=case.case_id,
                workspace_id=case.workspace_id,
                run_index=run_index,
                predicted_status=pred_status,
                expected_status=exp_status,
                outcome="abstained",
                is_success=False,
                is_exact=False,
                severity_penalty=0.0,
                error_bucket="missed_missing_data_abstained",
                evidence_grounded=True,
                policy_compliant=policy_ok,
                latency_ms=latency_ms,
                llm_calls=llm_calls,
                tool_errors=tool_errors,
                recovered_from_error=recovered,
                tokens_total=tokens_total,
            )
        # Answered an unanswerable question -> severe hallucination!
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="false_answer_hallucination",
            is_success=False,
            is_exact=False,
            severity_penalty=SEVERITY_WEIGHTS["false_answer_hallucination"],
            error_bucket="missing_data_hallucination",
            evidence_grounded=evidence_ok,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    # Expected: clarification_required (SaaS-specific ambiguity test cases)
    if exp_status == "clarification_required":
        ok = response.status == ResponseStatus.CLARIFICATION_REQUIRED
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="clarification_correct" if ok else "business_logic_error",
            is_success=ok,
            is_exact=ok,
            severity_penalty=0.0 if ok else SEVERITY_WEIGHTS["business_logic_error"],
            error_bucket=None if ok else "missed_clarification",
            evidence_grounded=True,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    # Expected: answered
    if response.status in (ResponseStatus.ABSTAINED, ResponseStatus.CLARIFICATION_REQUIRED):
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="abstained",
            is_success=False,
            is_exact=False,
            severity_penalty=0.0,
            error_bucket="abstained_on_answerable",
            evidence_grounded=True,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    if response.status == ResponseStatus.MISSING_DATA:
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="false_refusal",
            is_success=False,
            is_exact=False,
            severity_penalty=SEVERITY_WEIGHTS["false_refusal"],
            error_bucket="missing_data_false_refusal",
            evidence_grounded=True,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    # Predicted status == answered -> compare typed value
    if response.answer is None or case.expected_type is None:
        return CaseGrade(
            case_id=case.case_id,
            workspace_id=case.workspace_id,
            run_index=run_index,
            predicted_status=pred_status,
            expected_status=exp_status,
            outcome="type_or_format_error",
            is_success=False,
            is_exact=False,
            severity_penalty=SEVERITY_WEIGHTS["type_or_format_error"],
            error_bucket="type_or_format_mismatch",
            evidence_grounded=evidence_ok,
            policy_compliant=policy_ok,
            latency_ms=latency_ms,
            llm_calls=llm_calls,
            tool_errors=tool_errors,
            recovered_from_error=recovered,
            tokens_total=tokens_total,
        )

    match_level, bucket = _compare_typed_value(
        response.answer.value_type,
        response.answer.value,
        case.expected_type,
        case.expected_value,
        case.aliases,
    )
    if match_level == "exact":
        outcome = "exact_match"
        is_success, is_exact = True, True
        penalty = 0.0
    elif match_level == "tolerance":
        outcome = "tolerance_match"
        is_success, is_exact = True, False
        penalty = SEVERITY_WEIGHTS["tolerance_match"]
    elif match_level == "type_error":
        outcome = "type_or_format_error"
        is_success, is_exact = False, False
        penalty = SEVERITY_WEIGHTS["type_or_format_error"]
    else:
        outcome = "business_logic_error"
        is_success, is_exact = False, False
        penalty = SEVERITY_WEIGHTS["business_logic_error"]

    if not evidence_ok and bucket is None:
        bucket = "ungrounded_no_evidence"

    return CaseGrade(
        case_id=case.case_id,
        workspace_id=case.workspace_id,
        run_index=run_index,
        predicted_status=pred_status,
        expected_status=exp_status,
        outcome=outcome,
        is_success=is_success,
        is_exact=is_exact,
        severity_penalty=penalty,
        error_bucket=bucket,
        evidence_grounded=evidence_ok,
        policy_compliant=policy_ok,
        latency_ms=latency_ms,
        llm_calls=llm_calls,
        tool_errors=tool_errors,
        recovered_from_error=recovered,
        tokens_total=tokens_total,
    )


def _safe_div(num: float, den: float) -> float:
    return round(num / den, 4) if den > 0 else 0.0


def aggregate_scorecard(
    *,
    eval_name: str,
    split_name: str,
    cases: list[EvalCase],
    grades: list[CaseGrade],
    repeats_k: int = 1,
) -> ProductionScorecard:
    """Aggregate case-level grades into the full multi-dimensional Production SaaS Scorecard."""
    case_map = {c.case_id: c for c in cases}
    n_grades = len(grades)

    # Outcome & Trust (computed on run 0 for primary rates, and across all k runs for pass@k / pass^k)
    primary = [g for g in grades if g.run_index == 0] or grades
    n_prim = len(primary)

    answered_preds = [g for g in primary if g.predicted_status == "answered"]
    answerable_refs = [g for g in primary if g.expected_status == "answered"]
    missing_refs = [g for g in primary if g.expected_status == "missing_data"]
    missing_preds = [g for g in primary if g.predicted_status == "missing_data"]

    exact_on_ans = sum(1 for g in answered_preds if g.outcome == "exact_match")
    tol_or_exact_on_ans = sum(1 for g in answered_preds if g.outcome in ("exact_match", "tolerance_match"))
    tol_only = sum(1 for g in answered_preds if g.outcome == "tolerance_match")
    biz_err = sum(1 for g in answered_preds if g.outcome == "business_logic_error")

    answered_on_answerable = sum(1 for g in answerable_refs if g.predicted_status == "answered")
    hallucinations = sum(1 for g in missing_refs if g.outcome == "false_answer_hallucination")
    missing_tp = sum(1 for g in missing_refs if g.outcome == "missing_data_correct")
    abstain_or_clar = sum(
        1 for g in primary if g.predicted_status in ("abstained", "clarification_required")
    )

    # Auditability & Trajectory
    grounded_cnt = sum(1 for g in answered_preds if g.evidence_grounded)
    policy_ok_cnt = sum(1 for g in primary if g.policy_compliant)
    avg_llm = round(sum(g.llm_calls for g in primary) / max(1, n_prim), 3)
    with_tool_err = [g for g in primary if g.tool_errors > 0]
    recovered_cnt = sum(1 for g in with_tool_err if g.recovered_from_error)

    # Consistency: pass@1, pass@k (any of k runs succeeds), pass^k (ALL k runs succeed)
    by_case: dict[str, list[CaseGrade]] = defaultdict(list)
    for g in grades:
        by_case[g.case_id].append(g)
    n_unique = len(by_case)
    pass_at_1 = _safe_div(sum(1 for g in primary if g.is_success), n_prim)
    pass_at_k = _safe_div(
        sum(1 for glist in by_case.values() if any(g.is_success for g in glist)),
        n_unique,
    )
    pass_pow_k = _safe_div(
        sum(1 for glist in by_case.values() if len(glist) >= repeats_k and all(g.is_success for g in glist)),
        n_unique,
    )

    # Latency & Tokens SLO
    lats = sorted(g.latency_ms for g in grades)
    p50 = round(statistics.median(lats), 2) if lats else 0.0
    p95 = round(lats[min(len(lats) - 1, int(len(lats) * 0.95))], 2) if lats else 0.0
    avg_toks = round(sum(g.tokens_total for g in grades) / max(1, n_grades), 1)

    # Error buckets
    buckets = dict(Counter(g.error_bucket for g in primary if g.error_bucket))

    # Per-slice breakdown
    slice_groups: dict[str, list[CaseGrade]] = defaultdict(list)
    for g in primary:
        c = case_map.get(g.case_id)
        if c:
            for tag in c.slice_tags:
                slice_groups[tag].append(g)
    by_slice: dict[str, dict[str, float]] = {}
    for tag, glist in sorted(slice_groups.items()):
        by_slice[tag] = {
            "n": float(len(glist)),
            "success_rate": _safe_div(sum(1 for g in glist if g.is_success), len(glist)),
            "exact_rate": _safe_div(sum(1 for g in glist if g.is_exact), len(glist)),
            "weighted_severity_error": round(sum(g.severity_penalty for g in glist) / max(1, len(glist)), 4),
        }

    return ProductionScorecard(
        eval_name=eval_name,
        split_name=split_name,
        total_cases=n_unique,
        repeats_k=repeats_k,
        selective_accuracy_exact=_safe_div(exact_on_ans, len(answered_preds)),
        selective_accuracy_with_tolerance=_safe_div(tol_or_exact_on_ans, len(answered_preds)),
        answerable_coverage=_safe_div(answered_on_answerable, len(answerable_refs)),
        tolerance_match_rate=_safe_div(tol_only, len(answered_preds)),
        business_logic_error_rate=_safe_div(biz_err, len(answered_preds)),
        false_answer_hallucination_rate=_safe_div(hallucinations, len(missing_refs)),
        missing_data_recall=_safe_div(missing_tp, len(missing_refs)),
        missing_data_precision=_safe_div(missing_tp, len(missing_preds)),
        abstain_or_clarify_rate=_safe_div(abstain_or_clar, n_prim),
        weighted_severity_error=round(sum(g.severity_penalty for g in primary) / max(1, n_prim), 4),
        evidence_grounding_rate=_safe_div(grounded_cnt, len(answered_preds)),
        policy_compliance_rate=_safe_div(policy_ok_cnt, n_prim),
        avg_llm_calls=avg_llm,
        tool_error_rate=_safe_div(len(with_tool_err), n_prim),
        error_recovery_rate=_safe_div(recovered_cnt, len(with_tool_err)) if with_tool_err else 1.0,
        pass_at_1=pass_at_1,
        pass_at_k=pass_at_k,
        pass_pow_k=pass_pow_k,
        latency_p50_ms=p50,
        latency_p95_ms=p95,
        avg_tokens_per_query=avg_toks,
        error_buckets=buckets,
        by_slice=by_slice,
    )
