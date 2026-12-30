"""Independent Deterministic Verifier & Calibration Gate (code-enforced, never trusts LLM alone)."""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field
from typing import Any

from datamate.core.contracts.response import (
    AgentResponse,
    AnalyticalReport,
    EvidenceItem,
    FreshnessInfo,
    MissingDataDetail,
    ResponseStatus,
)

_ISO_DATE_OR_MONTH_RE = re.compile(r"^\d{4}-\d{2}(?:-\d{2})?$")

_CURRENCY_CANONICAL_PATTERNS: dict[str, re.Pattern[str]] = {
    "VND": re.compile(r"(?:\b(?:vnd|vnđ|đồng)\b|₫)", re.IGNORECASE),
    "USD": re.compile(r"(?:\b(?:usd|dollars?)\b|\$)", re.IGNORECASE),
    "EUR": re.compile(r"(?:\b(?:eur|euros?)\b|€)", re.IGNORECASE),
    "GBP": re.compile(r"(?:\b(?:gbp|pounds?)\b|£)", re.IGNORECASE),
    "JPY": re.compile(r"(?:\b(?:jpy|yen)\b|¥)", re.IGNORECASE),
}

_CURRENCY_STRIP_PATTERNS: dict[str, re.Pattern[str]] = {
    "VND": re.compile(r"\s*\b(?:VND|VNĐ|vnd|vnđ)\b"),
    "USD": re.compile(r"\s*\b(?:USD|usd)\b"),
    "EUR": re.compile(r"\s*\b(?:EUR|eur)\b"),
    "GBP": re.compile(r"\s*\b(?:GBP|gbp)\b"),
    "JPY": re.compile(r"\s*\b(?:JPY|jpy)\b"),
}


def detect_allowed_currencies(
    *,
    context_card: str = "",
    question: str = "",
    business_rules: str | None = None,
    explicit_currency: str | None = None,
) -> set[str]:
    """Deterministically detect which currency codes are grounded in workspace schema/profile/question."""
    allowed: set[str] = set()
    if explicit_currency and explicit_currency.strip():
        allowed.add(explicit_currency.strip().upper())
    haystack = "\n".join(p for p in (context_card, question, business_rules or "") if p)
    for code, pat in _CURRENCY_CANONICAL_PATTERNS.items():
        if pat.search(haystack):
            allowed.add(code)
    return allowed


def _strip_ungrounded_currencies(text: str, allowed_currencies: set[str]) -> str:
    """Remove invented currency codes (e.g. 'VND' on Northwind) while preserving exact numbers and prose."""
    out = text
    for code, pat in _CURRENCY_STRIP_PATTERNS.items():
        if code not in allowed_currencies:
            out = pat.sub("", out)
    # Collapse double spaces introduced by token removal without touching newlines
    out = re.sub(r"[ \t]{2,}", " ", out)
    out = re.sub(r" ([.,;:!?)])", r"\1", out)
    return out.strip()


def _sanitize_ungrounded_currency_response(
    response: AgentResponse,
    allowed_currencies: set[str],
) -> AgentResponse:
    """Code-level guarantee: nullify ungrounded currency `unit` and strip invented currency tokens in prose."""
    updates: dict[str, Any] = {}
    if response.answer is not None:
        ans = response.answer
        a_upd: dict[str, Any] = {}
        if ans.unit:
            u_up = ans.unit.strip().upper().replace("Đ", "D")
            if u_up in _CURRENCY_STRIP_PATTERNS and u_up not in allowed_currencies:
                a_upd["unit"] = None
        if ans.formatted:
            cleaned = _strip_ungrounded_currencies(ans.formatted, allowed_currencies)
            if cleaned != ans.formatted:
                a_upd["formatted"] = cleaned
        if a_upd:
            updates["answer"] = ans.model_copy(update=a_upd)

    if response.analysis is not None:
        rep = response.analysis
        rep_upd: dict[str, Any] = {}
        clean_exec = _strip_ungrounded_currencies(rep.executive_summary, allowed_currencies)
        if clean_exec != rep.executive_summary:
            rep_upd["executive_summary"] = clean_exec
        new_findings = []
        findings_changed = False
        for f in rep.findings:
            f_upd: dict[str, Any] = {}
            c_title = _strip_ungrounded_currencies(f.title, allowed_currencies)
            c_detail = _strip_ungrounded_currencies(f.detail, allowed_currencies)
            if c_title != f.title:
                f_upd["title"] = c_title
            if c_detail != f.detail:
                f_upd["detail"] = c_detail
            new_metrics = []
            metrics_changed = False
            for m in f.metrics:
                if m.unit:
                    mu = m.unit.strip().upper().replace("Đ", "D")
                    if mu in _CURRENCY_STRIP_PATTERNS and mu not in allowed_currencies:
                        new_metrics.append(m.model_copy(update={"unit": None}))
                        metrics_changed = True
                        continue
                new_metrics.append(m)
            if metrics_changed:
                f_upd["metrics"] = new_metrics
            if f_upd:
                new_findings.append(f.model_copy(update=f_upd))
                findings_changed = True
            else:
                new_findings.append(f)
        if findings_changed:
            rep_upd["findings"] = new_findings
        if rep_upd:
            updates["analysis"] = rep.model_copy(update=rep_upd)

    return response.model_copy(update=updates) if updates else response


def extract_observed_numbers(obj: object, *, limit: int = 400) -> list[float]:
    """Recursively collect numeric values observed in tool outputs (SQL rows, Python RESULT/CHARTS)."""
    found: list[float] = []

    def _walk(x: object) -> None:
        if len(found) >= limit:
            return
        if isinstance(x, bool) or x is None:
            return
        if isinstance(x, (int, float)):
            fx = float(x)
            if fx == fx:  # ignore NaN
                found.append(fx)
        elif isinstance(x, dict):
            for v in x.values():
                _walk(v)
        elif isinstance(x, (list, tuple)):
            for v in x:
                _walk(v)

    _walk(obj)
    return found


def _number_is_grounded(claimed: float, observed_pool: list[float]) -> bool:
    """Check whether a claimed metric/chart number matches an executed tool result.

    Accepts direct matches (including % scale x100 / /100 and sign flips) AND exact 2-operand
    deltas / ratios / % changes derived from observed SQL/Python values (e.g. a-b, a/b, (a-b)/b*100),
    preventing false-positive rejections on legitimate analytical ratios while blocking hallucinated numbers.
    """
    c = float(claimed)
    for obs in observed_pool:
        for candidate in (obs, obs * 100.0, obs / 100.0, -obs, -obs * 100.0, -obs / 100.0):
            tol = max(0.05, 0.01 * abs(candidate))
            if abs(c - candidate) <= tol:
                return True

    # Bounded pairwise exact derived diff / ratio / % change check (<0.1ms on <=50 unique floats)
    uniq: list[float] = []
    seen: set[float] = set()
    for v in observed_pool:
        rv = round(float(v), 6)
        if rv not in seen:
            seen.add(rv)
            uniq.append(float(v))
            if len(uniq) >= 50:
                break

    for i, a in enumerate(uniq):
        for j, b in enumerate(uniq):
            if i == j:
                continue
            derived = [a - b, a + b]
            if abs(b) > 1e-9:
                ratio = a / b
                pct_chg = ((a - b) / b) * 100.0
                derived.extend([ratio, ratio * 100.0, pct_chg, -pct_chg])
            for cand in derived:
                tol = max(0.05, 0.01 * abs(cand))
                if abs(c - cand) <= tol:
                    return True
    return False


def verify_analytical_report(
    report: AnalyticalReport,
    evidence_trail: list[EvidenceItem],
) -> list[str]:
    """Claim-Level Verifier: guarantees every cited evidence_id, metric, and chart point is grounded in execution."""
    violations: list[str] = []
    if not evidence_trail:
        return ["UNGROUNDED_ANALYSIS_NO_EVIDENCE_TRAIL"]
    if not report.executive_summary.strip():
        violations.append("EMPTY_EXECUTIVE_SUMMARY")

    ev_map = {e.evidence_id: e for e in evidence_trail}
    all_observed: list[float] = []
    for e in evidence_trail:
        all_observed.extend(e.observed_numbers)

    for h in report.hypotheses:
        if not h.evidence_ids:
            violations.append(f"HYPOTHESIS_MISSING_EVIDENCE:{h.id}")
        for eid in h.evidence_ids:
            if eid not in ev_map:
                violations.append(f"UNKNOWN_EVIDENCE_ID:{eid}")

    for idx, f in enumerate(report.findings):
        if not f.evidence_ids:
            violations.append(f"FINDING_MISSING_EVIDENCE:{idx}")
        finding_pool: list[float] = []
        for eid in f.evidence_ids:
            if eid not in ev_map:
                violations.append(f"UNKNOWN_EVIDENCE_ID:{eid}")
            else:
                finding_pool.extend(ev_map[eid].observed_numbers)
        pool = finding_pool or all_observed
        for m in f.metrics:
            if not _number_is_grounded(float(m.value), pool) and not _number_is_grounded(float(m.value), all_observed):
                violations.append(f"UNGROUNDED_METRIC_CLAIM:{m.label}={m.value}")

    for cidx, ch in enumerate(report.charts):
        if ch.evidence_id not in ev_map:
            violations.append(f"CHART_UNKNOWN_EVIDENCE:{ch.evidence_id}")
            continue
        ev_pool = ev_map[ch.evidence_id].observed_numbers or all_observed
        for pt in ch.data[:30]:
            yv = pt.get(ch.y_key)
            if isinstance(yv, (int, float)) and not isinstance(yv, bool):
                if not _number_is_grounded(float(yv), ev_pool):
                    violations.append(f"UNGROUNDED_CHART_VALUE:chart_{cidx}:{yv}")
                    break

    n_findings = len(report.findings)
    for ridx, rec in enumerate(report.recommendations):
        if n_findings > 0:
            if not rec.linked_findings or any(i < 0 or i >= n_findings for i in rec.linked_findings):
                violations.append(f"UNLINKED_RECOMMENDATION:{ridx}")

    return violations


@dataclass
class VerificationResult:
    passed: bool
    response: AgentResponse
    violations: list[str] = field(default_factory=list)
    repair_feedback: str | None = None


def verify_candidate_response(
    response: AgentResponse,
    *,
    workspace_date_min: str | None = None,
    workspace_date_max: str | None = None,
    known_guardrail_codes: set[str] | None = None,
    allow_unverified_missing_data: bool = True,
    allowed_currencies: set[str] | None = None,
) -> VerificationResult:
    """Run deterministic post-computation guardrails before releasing an AgentResponse."""
    violations: list[str] = []

    # Attach freshness metadata cleanly
    partial_warn = False
    if (
        response.period is not None
        and response.period.start_date
        and response.period.end_date
        and workspace_date_min
        and workspace_date_max
    ):
        try:
            p_start = dt.date.fromisoformat(response.period.start_date[:10])
            p_end = dt.date.fromisoformat(response.period.end_date[:10])
            w_min = dt.date.fromisoformat(workspace_date_min[:10])
            w_max = dt.date.fromisoformat(workspace_date_max[:10])

            # Hard Coverage Guard: period completely outside workspace data -> MUST be missing_data!
            if p_end < w_min or p_start > w_max:
                if response.status == ResponseStatus.ANSWERED:
                    overridden = response.model_copy(
                        update={
                            "status": ResponseStatus.MISSING_DATA,
                            "answer": None,
                            "missing_data_detail": MissingDataDetail(
                                reason=(
                                    f"Kỳ hỏi ({response.period.start_date}..{response.period.end_date}) nằm hoàn toàn "
                                    f"ngoài khoảng dữ liệu hiện có ({workspace_date_min}..{workspace_date_max})."
                                ),
                                guardrail_code="OUT_OF_DATE_COVERAGE",
                            ),
                            "freshness": FreshnessInfo(
                                workspace_date_min=workspace_date_min,
                                workspace_date_max=workspace_date_max,
                                partial_period_warning=False,
                            ),
                        }
                    )
                    return VerificationResult(
                        passed=True,
                        response=overridden,
                        violations=["OVERRIDDEN_OUT_OF_DATE_COVERAGE"],
                    )

            # Partial-period freshness flag (e.g., asking full week when data stops at Wednesday)
            if p_start <= w_max < p_end:
                partial_warn = True
        except ValueError:
            pass

    response = response.model_copy(
        update={
            "freshness": FreshnessInfo(
                workspace_date_min=workspace_date_min,
                workspace_date_max=workspace_date_max,
                partial_period_warning=partial_warn,
            )
        }
    )

    if response.status == ResponseStatus.MISSING_DATA and not allow_unverified_missing_data:
        has_evidence = response.evidence is not None and bool(response.evidence.code.strip())
        gcode = response.missing_data_detail.guardrail_code if response.missing_data_detail else None
        matched_known_guardrail = bool(
            gcode
            and (
                gcode == "OUT_OF_SCOPE"
                or (known_guardrail_codes and gcode in known_guardrail_codes)
            )
        )
        is_truly_out_of_coverage = False
        if (
            response.period is not None
            and response.period.start_date
            and response.period.end_date
            and workspace_date_min
            and workspace_date_max
        ):
            try:
                p_start = dt.date.fromisoformat(response.period.start_date[:10])
                p_end = dt.date.fromisoformat(response.period.end_date[:10])
                w_min = dt.date.fromisoformat(workspace_date_min[:10])
                w_max = dt.date.fromisoformat(workspace_date_max[:10])
                is_truly_out_of_coverage = (p_end < w_min) or (p_start > w_max)
            except ValueError:
                pass
        if not has_evidence and not matched_known_guardrail and not is_truly_out_of_coverage:
            return VerificationResult(
                passed=False,
                response=response,
                violations=["UNVERIFIED_MISSING_DATA_REFUSAL"],
                repair_feedback=(
                    f"Verifier rejected premature missing_data refusal (no SQL/schema check executed and no matching guardrail). "
                    f"Verify the workspace date coverage ({workspace_date_min}..{workspace_date_max}) and available columns/tables first; "
                    f"run SQL if the data exists, or confirm missing_data with the exact missing field."
                ),
            )

    if response.status != ResponseStatus.ANSWERED:
        return VerificationResult(passed=True, response=response)

    # Evidence Guard: every answered response MUST have executed real SQL/Python/TrustedAsset
    if response.evidence is None or not response.evidence.code.strip():
        violations.append("UNGROUNDED_ANSWER_NO_EXECUTION")
        return VerificationResult(
            passed=False,
            response=response,
            violations=violations,
            repair_feedback=(
                "Verifier rejected answer: you MUST execute `run_duckdb_sql` or `run_python_sandbox` "
                "to compute values from the database instead of answering from memory."
            ),
        )

    # SQL must actually read a workspace table; SELECT constants are not grounded evidence.
    if response.evidence.engine == "duckdb_sql" and not response.evidence.tables_used:
        violations.append("UNGROUNDED_SQL_NO_TABLE")
        return VerificationResult(
            passed=False,
            response=response,
            violations=violations,
            repair_feedback=(
                "Verifier rejected answer: the final SQL only computes constants or has no table reference. "
                "Run the calculation against the actual workspace table(s), then answer from that result."
            ),
        )

    # Reject pure exploratory schema-peek SQL (`SELECT * FROM tbl LIMIT 1..5` without WHERE/ORDER BY) as final evidence
    if response.evidence.engine == "duckdb_sql":
        sql_flat = " ".join(response.evidence.code.split())
        if re.match(
            r"^SELECT\s+\*\s+FROM\s+[\w\"`.]+\s+LIMIT\s+[1-5]\s*;?$",
            sql_flat,
            flags=re.IGNORECASE,
        ):
            violations.append("EXPLORATORY_PROBE_SQL_NOT_ANSWER")
            return VerificationResult(
                passed=False,
                response=response,
                violations=violations,
                repair_feedback=(
                    "Verifier rejected answer: your last SQL was only an exploratory `SELECT * ... LIMIT N` probe. "
                    "Execute the actual analytical SQL selecting the exact requested columns/metrics, then return your final answer."
                ),
            )

    # Strict Type & Format Sanity Guard (allows factoid `answer`, diagnostic `analysis`, or both)
    if response.answer is None and response.analysis is None:
        violations.append("MISSING_TYPED_ANSWER_PAYLOAD")
        return VerificationResult(
            passed=False,
            response=response,
            violations=violations,
            repair_feedback="Verifier rejected answer: `answer` or `analysis` payload is missing for status='answered'.",
        )

    if response.analysis is not None:
        report_violations = verify_analytical_report(response.analysis, response.evidence_trail)
        if report_violations:
            return VerificationResult(
                passed=False,
                response=response,
                violations=report_violations,
                repair_feedback=(
                    f"Claim-Level Verifier rejected AnalyticalReport ({', '.join(report_violations[:6])}). "
                    "Mọi evidence_id phải trùng với các bước ev_1..ev_k đã thực thi, mọi con số trong findings/charts "
                    "phải khớp chính xác dữ liệu trả về từ SQL/Python, và mọi recommendation phải gắn với linked_findings."
                ),
            )

    if allowed_currencies is not None and response.status == ResponseStatus.ANSWERED:
        response = _sanitize_ungrounded_currency_response(response, allowed_currencies)

    if response.answer is None:
        return VerificationResult(passed=True, response=response)

    vt = response.answer.value_type
    val = response.answer.value
    # Deterministic ISO date type normalization: "2025-09-01" or "2025-09" returned as string -> date
    if vt == "string" and isinstance(val, str) and _ISO_DATE_OR_MONTH_RE.match(val.strip()):
        response = response.model_copy(
            update={"answer": response.answer.model_copy(update={"value_type": "date", "value": val.strip()})}
        )
        vt = "date"
        val = val.strip()
    if vt in ("number", "percent"):
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            violations.append(f"INVALID_{vt.upper()}_TYPE")
    elif vt == "boolean":
        if not isinstance(val, bool):
            violations.append("INVALID_BOOLEAN_TYPE")
    elif vt == "date":
        if not isinstance(val, str) or not _ISO_DATE_OR_MONTH_RE.match(val.strip()):
            violations.append("INVALID_ISO_DATE_FORMAT")
    elif vt == "string":
        if not isinstance(val, str) or not val.strip():
            violations.append("INVALID_STRING_VALUE")
    elif vt == "list":
        if not isinstance(val, list):
            violations.append("INVALID_LIST_TYPE")
    elif vt == "table":
        if not isinstance(val, dict) or not isinstance(val.get("columns"), list) or not isinstance(val.get("rows"), list):
            violations.append("INVALID_TABLE_STRUCTURE")
    else:
        violations.append(f"UNKNOWN_VALUE_TYPE:{vt}")

    if violations:
        return VerificationResult(
            passed=False,
            response=response,
            violations=violations,
            repair_feedback=(
                f"Verifier format check failed ({', '.join(violations)}). "
                "Return valid JSON matching the exact typed answer contract."
            ),
        )

    return VerificationResult(passed=True, response=response)
