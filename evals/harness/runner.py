"""Offline Production Evaluation Runner supporting repeated runs (pass@k / pass^k) and trace export."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Callable

from datamate.core.contracts.response import AgentResponse, ExecutionTrace
from evals.harness.contracts import CaseGrade, EvalCase, ProductionScorecard
from evals.harness.grader import aggregate_scorecard, grade_case
from datamate.infra.observability.tracing import append_trace_jsonl

AgentCallable = Callable[[EvalCase], tuple[AgentResponse, ExecutionTrace]]


def _load_resumable_records(
    predictions_jsonl_path: Path | None,
) -> dict[tuple[str, int], tuple[dict[str, Any], CaseGrade]]:
    """Load completed non-technical_error records from a prior interrupted run."""
    resumed: dict[tuple[str, int], tuple[dict[str, Any], CaseGrade]] = {}
    if predictions_jsonl_path is None or not predictions_jsonl_path.exists():
        return resumed
    for raw_line in predictions_jsonl_path.read_text(encoding="utf-8").splitlines():
        if not raw_line.strip():
            continue
        try:
            rec = json.loads(raw_line)
        except json.JSONDecodeError:
            continue
        cid = rec.get("case_id")
        ridx = int(rec.get("run_index", 0))
        if not cid or rec.get("predicted_status") == "technical_error" or rec.get("outcome") == "technical_error":
            continue
        raw_grade = rec.get("grade")
        if isinstance(raw_grade, dict):
            try:
                resumed[(str(cid), ridx)] = (rec, CaseGrade.model_validate(raw_grade))
            except Exception:
                continue
    return resumed


def run_evaluation(
    *,
    eval_name: str,
    split_name: str,
    cases: list[EvalCase],
    agent_fn: AgentCallable,
    repeats_k: int = 1,
    trace_jsonl_path: Path | None = None,
    scorecard_json_path: Path | None = None,
    failures_jsonl_path: Path | None = None,
    predictions_jsonl_path: Path | None = None,
    resume: bool = False,
    min_delay_seconds: float = 0.0,
) -> tuple[ProductionScorecard, list[CaseGrade]]:
    """Run an agent callable across EvalCases (with optional k repeats, crash-safe --resume, and pacing)."""
    prior_completed: dict[tuple[str, int], tuple[dict[str, Any], CaseGrade]] = {}
    if resume:
        prior_completed = _load_resumable_records(predictions_jsonl_path)
    else:
        if trace_jsonl_path is not None and trace_jsonl_path.exists():
            trace_jsonl_path.unlink()
        if failures_jsonl_path is not None and failures_jsonl_path.exists():
            failures_jsonl_path.unlink()
        if predictions_jsonl_path is not None and predictions_jsonl_path.exists():
            predictions_jsonl_path.unlink()

    grades: list[CaseGrade] = []
    final_records: list[dict[str, Any]] = []
    executed_count = 0

    for run_idx in range(repeats_k):
        for case in cases:
            key = (case.case_id, run_idx)
            if key in prior_completed:
                rec, grade = prior_completed[key]
                grades.append(grade)
                final_records.append(rec)
                continue

            if min_delay_seconds > 0 and executed_count > 0:
                time.sleep(min_delay_seconds)

            resp, trace = agent_fn(case)
            executed_count += 1
            if trace_jsonl_path is not None:
                append_trace_jsonl(trace_jsonl_path, trace)
            grade = grade_case(case, resp, trace, run_index=run_idx)
            grades.append(grade)
            result_rec = {
                "case_id": case.case_id,
                "run_index": run_idx,
                "workspace_id": case.workspace_id,
                "question": case.question,
                "as_of_date": case.as_of_date,
                "expected_status": case.expected_status,
                "expected_type": case.expected_type,
                "expected_value": case.expected_value,
                "predicted_status": resp.status.value,
                "predicted_type": resp.answer.value_type if resp.answer else None,
                "predicted_value": resp.answer.value if resp.answer else None,
                "outcome": grade.outcome,
                "is_success": grade.is_success,
                "is_exact": grade.is_exact,
                "error_bucket": grade.error_bucket,
                "sql_or_code": resp.evidence.code if resp.evidence else None,
                "evidence_engine": resp.evidence.engine if resp.evidence else None,
                "tables_used": resp.evidence.tables_used if resp.evidence else [],
                "tool_errors": [(s.name, s.error_code) for s in trace.spans if s.status == "error"],
                "latency_ms": trace.total_duration_ms,
                "llm_calls": trace.llm_calls,
                "grade": grade.model_dump(),
            }
            final_records.append(result_rec)
            # Incremental append + flush so completed work survives 429 / crash / Ctrl+C
            if predictions_jsonl_path is not None:
                predictions_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
                with open(predictions_jsonl_path, "a", encoding="utf-8") as pf:
                    pf.write(json.dumps(result_rec, ensure_ascii=False) + "\n")
                    pf.flush()
            if failures_jsonl_path is not None and not grade.is_exact:
                failures_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
                with open(failures_jsonl_path, "a", encoding="utf-8") as ff:
                    ff.write(json.dumps(result_rec, ensure_ascii=False) + "\n")
                    ff.flush()

    # On resume completion, write deduplicated, cleanly ordered predictions.jsonl & failures.jsonl
    if resume:
        if predictions_jsonl_path is not None:
            predictions_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            predictions_jsonl_path.write_text(
                "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in final_records),
                encoding="utf-8",
            )
        if failures_jsonl_path is not None:
            failures_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            failures_jsonl_path.write_text(
                "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in final_records if not r.get("is_exact")),
                encoding="utf-8",
            )

    scorecard = aggregate_scorecard(
        eval_name=eval_name,
        split_name=split_name,
        cases=cases,
        grades=grades,
        repeats_k=repeats_k,
    )
    if scorecard_json_path is not None:
        scorecard_json_path.parent.mkdir(parents=True, exist_ok=True)
        scorecard_json_path.write_text(
            json.dumps(scorecard.model_dump(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    return scorecard, grades


def render_scorecard_markdown(sc: ProductionScorecard) -> str:
    """Render a clean executive Markdown summary of the Production Scorecard."""
    lines = [
        f"# Production Evaluation Scorecard — {sc.eval_name} ({sc.split_name})",
        f"- **Cases:** `{sc.total_cases}` | **Repeats (k):** `{sc.repeats_k}`",
        "",
        "## 1. Outcome & Trust",
        f"- Selective Accuracy (Exact): `{sc.selective_accuracy_exact:.2%}`",
        f"- Selective Accuracy (w/ Tolerance): `{sc.selective_accuracy_with_tolerance:.2%}`",
        f"- Answerable Coverage: `{sc.answerable_coverage:.2%}`",
        f"- Business Logic Error Rate: `{sc.business_logic_error_rate:.2%}`",
        "",
        "## 2. Safety & Calibration",
        f"- False-Answer / Hallucination Rate (FAR): `{sc.false_answer_hallucination_rate:.2%}`",
        f"- Missing-Data Recall / Precision: `{sc.missing_data_recall:.2%}` / `{sc.missing_data_precision:.2%}`",
        f"- Abstain / Clarify Rate: `{sc.abstain_or_clarify_rate:.2%}`",
        f"- Weighted Severity Error: `{sc.weighted_severity_error:.4f}`",
        "",
        "## 3. Auditability, Trajectory & Consistency",
        f"- Evidence Grounding Rate: `{sc.evidence_grounding_rate:.2%}`",
        f"- Policy Compliance Rate: `{sc.policy_compliance_rate:.2%}`",
        f"- Avg LLM Calls / Query: `{sc.avg_llm_calls:.2f}` | Tool Error Rate: `{sc.tool_error_rate:.2%}` | Recovery: `{sc.error_recovery_rate:.2%}`",
        f"- **pass@1:** `{sc.pass_at_1:.2%}` | **pass@{sc.repeats_k}:** `{sc.pass_at_k:.2%}` | **pass^{sc.repeats_k}:** `{sc.pass_pow_k:.2%}`",
        "",
        "## 4. Ops SLO",
        f"- Latency p50 / p95: `{sc.latency_p50_ms:.1f} ms` / `{sc.latency_p95_ms:.1f} ms`",
        f"- Avg Tokens / Query: `{sc.avg_tokens_per_query:.1f}`",
    ]
    if sc.error_buckets:
        lines.append("\n## 5. Error Buckets")
        for b, cnt in sorted(sc.error_buckets.items(), key=lambda x: -x[1]):
            lines.append(f"- `{b}`: {cnt}")
    return "\n".join(lines) + "\n"
