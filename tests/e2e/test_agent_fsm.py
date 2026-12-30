"""End-to-end local CPU tests: Bronze->Silver->Gold -> DataMateAgent (MockModelClient) -> Verifier -> Eval Harness."""

from __future__ import annotations

import json
from pathlib import Path

from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.infra.llm.client import MockModelClient, ModelTurn, ToolCall
from datamate.core.config import DataMateConfig
from datamate.ingestion.pipeline import IngestPipeline
from datamate.core.contracts.response import ResponseStatus
from evals.harness.contracts import EvalCase
from evals.harness.runner import run_evaluation
from datamate.infra.observability.metrics import MetricsRegistry


def _ingest_sample_workspace(tmp_path: Path):
    up = tmp_path / "shop"
    up.mkdir()
    (up / "HoaDon.csv").write_text(
        "MaHoaDon,NgayLap,TrangThai,TenHang,SoLuong,ThanhTien\n"
        "HD01,01/05/2025,Hoàn thành,Cà phê sữa (M),2,70000\n"
        "HD02,02/05/2025,Hoàn thành,Trà đào cam sả (M),3,120000\n"
        "HD03,03/05/2025,Huỷ,Cà phê sữa (M),5,175000\n",
        encoding="utf-8-sig",
    )
    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipe = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipe.ingest_directory(workspace_id="ws_e2e", directory=up)
    gold_path = pipe.object_store.resolve_path(manifest.gold_duckdb_key)
    sem_yaml = pipe.object_store.get_bytes(manifest.semantic_model_key).decode("utf-8")
    return manifest, gold_path, sem_yaml


def test_agent_fsm_parallel_grounding_sql_and_eval_harness(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_sample_workspace(tmp_path)

    # Scripted 3-turn trajectory: (1) parallel time + entity grounding -> (2) SQL -> (3) final JSON
    turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(id="c1", name="resolve_time_window", arguments={"intent": "month", "month": 5, "year": 2025}),
                ToolCall(id="c2", name="resolve_entity", arguments={"query": "ca phe sua"}),
            ],
            tokens_in=800,
            tokens_out=60,
        ),
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c3",
                    name="run_duckdb_sql",
                    arguments={
                        "sql": (
                            "SELECT SUM(thanh_tien) AS rev FROM hoa_don "
                            "WHERE trang_thai = 'Hoàn thành' AND ten_hang = 'Cà phê sữa (M)' "
                            "AND ngay_lap BETWEEN '2025-05-01' AND '2025-05-31'"
                        )
                    },
                )
            ],
            tokens_in=950,
            tokens_out=75,
        ),
        ModelTurn(
            content=json.dumps(
                {
                    "status": "answered",
                    "answer": {"value_type": "number", "value": 70000, "unit": "VND", "formatted": "70.000 đ"},
                    "applied_rules": ["Bỏ đơn huỷ"],
                },
                ensure_ascii=False,
            ),
            tokens_in=1050,
            tokens_out=55,
        ),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns))

    case = EvalCase(
        case_id="q_e2e_1",
        workspace_id="ws_e2e",
        question="thang 5/2025 ca phe sua ban duoc bao nhieu tien",
        as_of_date="2025-05-10",
        expected_status="answered",
        expected_type="number",
        expected_value=70000,
        slice_tags=["no_diacritics", "type:number"],
    )

    def _run_case(c: EvalCase):
        return agent.answer_question(
            workspace_id=c.workspace_id,
            snapshot_id=manifest.snapshot_id,
            question_id=c.case_id,
            question=c.question,
            as_of_date=c.as_of_date,
            gold_duckdb_path=gold_path,
            semantic_model_yaml=sem_yaml,
            workspace_date_min="2025-05-01",
            workspace_date_max="2025-05-03",
        )

    scorecard, grades = run_evaluation(
        eval_name="e2e_cpu_mock",
        split_name="local",
        cases=[case],
        agent_fn=_run_case,
        repeats_k=1,
    )
    assert scorecard.selective_accuracy_exact == 1.0
    assert scorecard.evidence_grounding_rate == 1.0
    assert scorecard.avg_llm_calls == 3.0
    assert grades[0].outcome == "exact_match"


def test_verifier_overrides_out_of_coverage_zero_to_missing_data(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_sample_workspace(tmp_path)

    # Model mistakenly returns 0 for Jan 2024 (outside workspace coverage 2025-05-01..2025-05-03)
    turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(id="c1", name="resolve_time_window", arguments={"intent": "month", "month": 1, "year": 2024}),
                ToolCall(id="c2", name="run_duckdb_sql", arguments={"sql": "SELECT COALESCE(SUM(thanh_tien), 0) FROM hoa_don WHERE ngay_lap BETWEEN '2024-01-01' AND '2024-01-31'"}),
            ],
            tokens_in=700,
            tokens_out=60,
        ),
        ModelTurn(
            content=json.dumps(
                {
                    "status": "answered",
                    "answer": {"value_type": "number", "value": 0, "unit": "VND"},
                }
            ),
            tokens_in=800,
            tokens_out=40,
        ),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns))
    resp, _ = agent.answer_question(
        workspace_id="ws_e2e",
        snapshot_id=manifest.snapshot_id,
        question_id="q_oor",
        question="doanh thu thang 1/2024",
        as_of_date="2025-05-10",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-03",
    )
    assert resp.status == ResponseStatus.MISSING_DATA
    assert resp.missing_data_detail is not None
    assert resp.missing_data_detail.guardrail_code == "OUT_OF_DATE_COVERAGE"


def test_verifier_rejects_ungrounded_answer_and_triggers_self_repair(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_sample_workspace(tmp_path)

    # Turn 1: LLM tries to guess without running SQL -> Verifier rejects -> Turn 2: runs SQL -> Turn 3: grounded answer!
    turns = [
        ModelTurn(
            content=json.dumps({"status": "answered", "answer": {"value_type": "number", "value": 999999}}),
            tokens_in=500,
            tokens_out=30,
        ),
        ModelTurn(
            tool_calls=[
                ToolCall(id="c1", name="run_duckdb_sql", arguments={"sql": "SELECT SUM(thanh_tien) FROM hoa_don WHERE trang_thai = 'Hoàn thành'"}),
            ],
            tokens_in=650,
            tokens_out=45,
        ),
        ModelTurn(
            content=json.dumps({"status": "answered", "answer": {"value_type": "number", "value": 190000, "unit": "VND"}}),
            tokens_in=750,
            tokens_out=35,
        ),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns))
    resp, trace = agent.answer_question(
        workspace_id="ws_e2e",
        snapshot_id=manifest.snapshot_id,
        question_id="q_repair",
        question="tong doanh thu",
        as_of_date="2025-05-10",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-03",
    )
    assert resp.status == ResponseStatus.ANSWERED
    assert resp.answer is not None and resp.answer.value == 190000
    assert resp.evidence is not None and "hoa_don" in resp.evidence.tables_used
    assert trace.llm_calls == 3
