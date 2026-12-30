"""Unit tests for Production Evaluation Harness: SaaS grader, pass@k/pass^k, and Waterfall Tracer."""

from __future__ import annotations

import json
from pathlib import Path

from datamate.core.contracts.response import (
    AgentResponse,
    ClarificationRequest,
    EvidencePayload,
    MissingDataDetail,
    ResponseStatus,
    TypedAnswer,
)
from evals.harness.contracts import EvalCase
from evals.harness.grader import grade_case
from evals.harness.runner import render_scorecard_markdown, run_evaluation
from datamate.infra.observability.tracing import TraceRecorder


def _ev() -> EvidencePayload:
    return EvidencePayload(
        engine="duckdb_sql",
        code="SELECT SUM(thanh_tien) FROM don_hang",
        tables_used=["don_hang"],
        lineage_id="lin_test",
    )


def test_grader_exact_tolerance_alias_table_and_hallucination():
    # 1. Tolerance match (off by 1 VND -> near match, severity 0.25, still succeeds under tolerance)
    c_num = EvalCase(
        case_id="q1",
        workspace_id="biz_1",
        question="doanh thu",
        as_of_date="2026-08-27",
        expected_status="answered",
        expected_type="number",
        expected_value=48250000,
    )
    r_tol = AgentResponse(
        trace_id="t1",
        workspace_id="biz_1",
        snapshot_id="s1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="number", value=48250001, unit="VND"),
        evidence=_ev(),
    )
    g1 = grade_case(c_num, r_tol)
    assert g1.outcome == "tolerance_match"
    assert g1.is_success is True
    assert g1.is_exact is False
    assert g1.severity_penalty == 0.25

    # 2. String match via alias code
    c_str = EvalCase(
        case_id="q2",
        workspace_id="biz_1",
        question="sp ban chay",
        as_of_date="2026-08-27",
        expected_status="answered",
        expected_type="string",
        expected_value="Xi măng Hà Tiên PCB40 bao 50kg",
        aliases=["SP0001"],
    )
    r_alias = AgentResponse(
        trace_id="t2",
        workspace_id="biz_1",
        snapshot_id="s1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="string", value="sp0001"),
        evidence=_ev(),
    )
    g2 = grade_case(c_str, r_alias)
    assert g2.outcome == "exact_match"
    assert g2.is_exact is True

    # 3. Table matching (row order independent + alias support)
    c_tbl = EvalCase(
        case_id="q3",
        workspace_id="biz_1",
        question="top 2 khach no",
        as_of_date="2026-08-27",
        expected_status="answered",
        expected_type="table",
        expected_value={"columns": ["khach_hang", "so_tien_no"], "rows": [["Chị Lan", 3200000], ["Anh Tú", 1500000]]},
        aliases=[["KH01"], ["KH02"]],
    )
    r_tbl = AgentResponse(
        trace_id="t3",
        workspace_id="biz_1",
        snapshot_id="s1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(
            value_type="table",
            value={"columns": ["kh", "no"], "rows": [["KH02", 1500000], ["Chị Lan", 3200000]]},
        ),
        evidence=_ev(),
    )
    g3 = grade_case(c_tbl, r_tbl)
    assert g3.outcome == "exact_match"

    # 4. Hallucinating an answer on missing_data gets heaviest penalty (3.0)
    c_miss = EvalCase(
        case_id="q4",
        workspace_id="biz_1",
        question="lai gop thang nay",
        as_of_date="2026-08-27",
        expected_status="missing_data",
    )
    r_halluc = AgentResponse(
        trace_id="t4",
        workspace_id="biz_1",
        snapshot_id="s1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="number", value=12000000),
        evidence=_ev(),
    )
    g4 = grade_case(c_miss, r_halluc)
    assert g4.outcome == "false_answer_hallucination"
    assert g4.severity_penalty == 3.0
    assert g4.error_bucket == "missing_data_hallucination"


def test_eval_runner_pass_at_k_pass_pow_k_and_waterfall_trace(tmp_path: Path):
    cases = [
        EvalCase(
            case_id="stable_ok",
            workspace_id="biz_1",
            question="doanh thu",
            as_of_date="2026-08-27",
            expected_status="answered",
            expected_type="number",
            expected_value=100,
            slice_tags=["type:number"],
        ),
        EvalCase(
            case_id="flaky_case",
            workspace_id="biz_1",
            question="so don",
            as_of_date="2026-08-27",
            expected_status="answered",
            expected_type="number",
            expected_value=50,
            slice_tags=["type:number"],
        ),
        EvalCase(
            case_id="missing_ok",
            workspace_id="biz_1",
            question="khach o duong Hai Ba Trung",
            as_of_date="2026-08-27",
            expected_status="missing_data",
            slice_tags=["missing_data"],
        ),
    ]

    flaky_calls = {"n": 0}

    def mock_agent(case: EvalCase):
        tr = TraceRecorder(workspace_id=case.workspace_id, question_id=case.case_id)
        with tr.span("llm:plan", kind="llm") as sp:
            sp.record_tokens(500, 120)
        if case.case_id == "missing_ok":
            resp = AgentResponse(
                trace_id=tr.trace_id,
                workspace_id=case.workspace_id,
                snapshot_id="s1",
                status=ResponseStatus.MISSING_DATA,
                missing_data_detail=MissingDataDetail(
                    reason="Không có cột địa chỉ", guardrail_code="MISSING_CUSTOMER_ADDRESS"
                ),
            )
            return resp, tr.finalize(final_succeeded=True)

        if case.case_id == "flaky_case":
            flaky_calls["n"] += 1
            with tr.span("tool:run_duckdb_sql", kind="tool") as sp:
                if flaky_calls["n"] == 2:
                    sp.set_error("SQLSyntaxError")
            val = 50 if flaky_calls["n"] != 2 else 999  # fails on run 2 of 3!
        else:
            with tr.span("tool:run_duckdb_sql", kind="tool"):
                pass
            val = 100

        resp = AgentResponse(
            trace_id=tr.trace_id,
            workspace_id=case.workspace_id,
            snapshot_id="s1",
            status=ResponseStatus.ANSWERED,
            answer=TypedAnswer(value_type="number", value=val),
            evidence=_ev(),
        )
        return resp, tr.finalize(final_succeeded=(val != 999))

    trace_path = tmp_path / "traces.jsonl"
    sc_path = tmp_path / "scorecard.json"
    predictions_path = tmp_path / "predictions.jsonl"
    sc, _ = run_evaluation(
        eval_name="mock_baseline",
        split_name="unit",
        cases=cases,
        agent_fn=mock_agent,
        repeats_k=3,
        trace_jsonl_path=trace_path,
        scorecard_json_path=sc_path,
        predictions_jsonl_path=predictions_path,
    )

    # All 3 cases pass at least once -> pass@3 = 1.0, but flaky_case failed run 2 -> pass^3 = 2/3
    assert sc.pass_at_1 == 1.0
    assert sc.pass_at_k == 1.0
    assert abs(sc.pass_pow_k - 0.6667) < 0.001
    assert sc.missing_data_recall == 1.0
    assert sc.false_answer_hallucination_rate == 0.0
    assert sc.evidence_grounding_rate == 1.0
    assert trace_path.exists()
    assert len(trace_path.read_text(encoding="utf-8").splitlines()) == 9  # 3 cases x 3 repeats
    prediction_rows = [json.loads(line) for line in predictions_path.read_text(encoding="utf-8").splitlines()]
    assert len(prediction_rows) == 9
    assert {row["run_index"] for row in prediction_rows} == {0, 1, 2}
    md = render_scorecard_markdown(sc)
    assert "pass^3" in md


def test_eval_runner_resume_skips_completed_and_retries_technical_error(tmp_path: Path):
    cases = [
        EvalCase(
            case_id="c_ok",
            workspace_id="biz_1",
            question="doanh thu",
            as_of_date="2026-08-27",
            expected_status="answered",
            expected_type="number",
            expected_value=100,
        ),
        EvalCase(
            case_id="c_429",
            workspace_id="biz_1",
            question="so don",
            as_of_date="2026-08-27",
            expected_status="answered",
            expected_type="number",
            expected_value=50,
        ),
    ]
    invoked: list[str] = []
    phase = {"second": False}

    def agent_fn(case: EvalCase):
        invoked.append(case.case_id)
        tr = TraceRecorder(workspace_id=case.workspace_id, question_id=case.case_id)
        if case.case_id == "c_429" and not phase["second"]:
            resp = AgentResponse(
                trace_id=tr.trace_id,
                workspace_id=case.workspace_id,
                snapshot_id="s1",
                status=ResponseStatus.TECHNICAL_ERROR,
                error_code="HTTPStatusError",
            )
            return resp, tr.finalize(final_succeeded=False)
        val = 100 if case.case_id == "c_ok" else 50
        resp = AgentResponse(
            trace_id=tr.trace_id,
            workspace_id=case.workspace_id,
            snapshot_id="s1",
            status=ResponseStatus.ANSWERED,
            answer=TypedAnswer(value_type="number", value=val),
            evidence=_ev(),
        )
        return resp, tr.finalize(final_succeeded=True)

    pred_path = tmp_path / "predictions.jsonl"
    fail_path = tmp_path / "failures.jsonl"
    trace_path = tmp_path / "traces.jsonl"
    sc1, _ = run_evaluation(
        eval_name="resume_test",
        split_name="unit",
        cases=cases,
        agent_fn=agent_fn,
        trace_jsonl_path=trace_path,
        failures_jsonl_path=fail_path,
        predictions_jsonl_path=pred_path,
        resume=False,
    )
    assert sc1.pass_at_1 == 0.5
    assert invoked == ["c_ok", "c_429"]

    # Second run with resume=True: c_ok MUST be skipped, c_429 MUST be retried and pass!
    invoked.clear()
    phase["second"] = True
    sc2, _ = run_evaluation(
        eval_name="resume_test",
        split_name="unit",
        cases=cases,
        agent_fn=agent_fn,
        trace_jsonl_path=trace_path,
        failures_jsonl_path=fail_path,
        predictions_jsonl_path=pred_path,
        resume=True,
    )
    assert invoked == ["c_429"]
    assert sc2.pass_at_1 == 1.0
    assert len(pred_path.read_text(encoding="utf-8").splitlines()) == 2
    assert fail_path.read_text(encoding="utf-8").strip() == ""
