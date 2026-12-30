"""Unit tests covering:
- Empirical auto_detect_business_keys (PK vs order_key vs fail-closed)
- Multi-table carry-forward during incremental/upsert ingest
- Claim-Level Verifier grounded pairwise ratios/deltas vs hallucination rejection
- Multi-layer Code-Based Graders & OnlineEvalRecorder
"""

from __future__ import annotations

from pathlib import Path

from datamate.agent.guardrails.verifier import _number_is_grounded
from datamate.core.config import DataMateConfig
from datamate.infra.observability.online_eval import OnlineEvalRecorder
from datamate.infra.storage.catalog_store import SQLiteCatalogStore
from datamate.infra.storage.object_store import LocalObjectStore
from datamate.ingestion.pipeline import IngestPipeline
from evals.agent_eval.graders import grade_code_layers


def test_verifier_accepts_grounded_ratios_and_rejects_hallucinations() -> None:
    observed = [65000.0, 20000.0, 50000.0, 100.0]
    # Exact observed, diff (65k-20k=45k), ratio (65k/20k=3.25), % jump ((65k-20k)/20k*100=225)
    assert _number_is_grounded(65000.0, observed)
    assert _number_is_grounded(45000.0, observed)
    assert _number_is_grounded(3.25, observed)
    assert _number_is_grounded(225.0, observed)
    # Arbitrary invented number MUST still be rejected
    assert not _number_is_grounded(987654.0, observed)
    assert not _number_is_grounded(42.7, observed)


def test_pipeline_auto_upsert_and_multitable_carry_forward(tmp_path: Path) -> None:
    cfg = DataMateConfig(data_root=tmp_path / ".dm")
    obj = LocalObjectStore(cfg.object_store_root)
    cat = SQLiteCatalogStore(cfg.catalog_db_path)
    pipe = IngestPipeline(config=cfg, object_store=obj, catalog_store=cat)

    f1 = tmp_path / "orders.csv"
    f1.write_text(
        "order_id,ngay,updated_at,trang_thai,doanh_thu\n"
        "DH1,2026-01-01,2026-01-01 10:00:00,completed,1000\n"
        "DH2,2026-01-02,2026-01-02 10:00:00,completed,2000\n",
        encoding="utf-8",
    )
    m1, _ = pipe.ingest_files(workspace_id="ws_t", input_files=[("orders.csv", f1)], ingest_mode="full_replace")
    assert m1.silver_tables[0].row_count == 2

    # Upsert delta updating DH2 -> returned and inserting DH3 (no explicit primary_keys passed!)
    f2 = tmp_path / "orders.csv"
    f2.write_text(
        "order_id,ngay,updated_at,trang_thai,doanh_thu\n"
        "DH2,2026-01-02,2026-01-05 10:00:00,returned,2000\n"
        "DH3,2026-01-03,2026-01-03 10:00:00,completed,3000\n",
        encoding="utf-8",
    )
    m2, _ = pipe.ingest_files(workspace_id="ws_t", input_files=[("orders.csv", f2)], ingest_mode="upsert")
    assert m2.silver_tables[0].row_count == 3  # 2 + 1 inserted, 1 updated, 0 double-counted!

    # Upload a brand-new 2nd table inventory.csv in upsert mode -> MUST carry forward `orders`!
    f3 = tmp_path / "inventory.csv"
    f3.write_text("sku,ton_kho\nSKU1,0\nSKU2,50\n", encoding="utf-8")
    m3, _ = pipe.ingest_files(workspace_id="ws_t", input_files=[("inventory.csv", f3)], ingest_mode="upsert")
    names = sorted(t.table_name for t in m3.silver_tables)
    assert names == ["inventory", "orders"]


def test_multilayer_code_grader_and_online_eval_recorder(tmp_path: Path) -> None:
    case = {
        "expected_statuses": ["answered"],
        "must_contain_any_groups": [["854,784"]],
        "forbid_invented_vnd": True,
        "max_llm_calls": 5,
        "min_sql_queries": 1,
        "latency_slo_ms": 20000,
    }
    good = grade_code_layers(
        case,
        http_status=200,
        resp={
            "status": "answered",
            "answer": {"formatted": "Doanh thu giảm 854,784 so với năm trước."},
            "evidence": {"code": "SELECT SUM(rev) FROM orders"},
        },
        trace_summary={"llm_calls": 2, "tool_calls": 1},
        latency_ms=3500.0,
    )
    assert good.outcome_score == 1.0
    assert good.trajectory_score == 1.0

    # Invented VND currency on non-VND dataset must reduce outcome_score
    bad_curr = grade_code_layers(
        case,
        http_status=200,
        resp={
            "status": "answered",
            "answer": {"formatted": "Doanh thu giảm 854,784 VND."},
            "evidence": {"code": "SELECT SUM(rev) FROM orders"},
        },
        trace_summary={"llm_calls": 2, "tool_calls": 1},
        latency_ms=3500.0,
    )
    assert bad_curr.outcome_score < 1.0
    assert not bad_curr.outcome_checks["no_invented_currency_vnd"]

    # OnlineEvalRecorder captures traces & regression candidates cleanly
    rec = OnlineEvalRecorder(tmp_path)
    rec._record_sync(
        workspace_id="ws_1",
        role_id="owner",
        question="test",
        response_dict={"status": "answered", "evidence": {"code": "SELECT 1"}},
        trace_summary={"trace_id": "t1", "total_duration_ms": 2000.0, "llm_calls": 2, "tool_calls": 1},
    )
    rec._record_sync(
        workspace_id="ws_1",
        role_id="owner",
        question="slow ungrounded",
        response_dict={"status": "answered"},
        trace_summary={"trace_id": "t2", "total_duration_ms": 25000.0, "llm_calls": 8, "tool_calls": 5},
    )
    rec.record_user_feedback(workspace_id="ws_1", turn_id="turn_9", rating="down", note="wrong unit")
    s = rec.summarize("ws_1")
    assert s["total_traces"] == 2
    assert s["evidence_grounding_rate"] == 0.5
    assert s["flagged_candidates"] == 1
    assert (tmp_path / "regression_candidates.jsonl").exists()
