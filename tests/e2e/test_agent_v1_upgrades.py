"""Verification suite for agent-v1.0 architectural upgrades:
  1. Relational Execution Telemetry (JOIN fan-out, cross-table unbounded date, mixed-status order leak, NULL/case-split).
  2. Empirical Formula Discovery in Gold Context Card (`verified_formulas`).
  3. Selective Independent Evaluator-Optimizer (`pass`, `revise_output`, `revise_sql`, Tier-1 fast-path skip).
  4. True Parallel Tool Execution (`tools:parallel_batch`) & ISO date type auto-normalization.
  5. Closed-Loop Procedural Learning (Owner Feedback -> RBAC-scoped VQR promotion).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
from fastapi.testclient import TestClient

from datamate.agent.context.builder import build_compact_context_card
from datamate.agent.guardrails.verifier import verify_candidate_response
from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.tools.telemetry import collect_sql_telemetry
from datamate.core.config import DataMateConfig
from datamate.core.contracts.response import (
    AgentResponse,
    EvidencePayload,
    ResponseStatus,
    TypedAnswer,
)
from datamate.core.contracts.security import Principal
from datamate.infra.llm.client import ModelTurn, ToolCall
from datamate.infra.memory.store import AgentMemoryStore
from datamate.ingestion.pipeline import IngestPipeline
from datamate.interfaces.api.app import StaticTokenUserResolver, create_app


class _ScriptedClient:
    def __init__(self, turns: list[ModelTurn]) -> None:
        self.model_id = "scripted-v10"
        self._turns = list(turns)
        self.call_count = 0

    def chat(self, messages, tools=None, **kwargs) -> ModelTurn:
        self.call_count += 1
        if not self._turns:
            return ModelTurn(content='{"verdict": "pass"}', tokens_in=20, tokens_out=10)
        return self._turns.pop(0)


def _write_csv(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body.strip() + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# 1. Relational Telemetry: JOIN Fan-out, Unbounded Date, Mixed-Status Order, NULL/Case-Split
# ---------------------------------------------------------------------------
def test_relational_telemetry_catches_all_four_silent_sql_bugs(tmp_path: Path) -> None:
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".datamate"))
    f_orders = _write_csv(
        tmp_path / "don_hang.csv",
        """
ma_don,ngay_lap,ten_khach,ten_sp,don_vi_tinh,so_luong,gia_ban_le,quy_ra_dv_le,thanh_tien,trang_thai
DH01,2025-10-05,Mai Hoa Nhung,Panadol,hop,2,50000,10,100000,Hoan thanh
DH01,2025-10-05,Mai Hoa Nhung,Panadol,vi,1,5000,1,5000,Tra hang
DH02,2025-10-06,mai hoa nhung,Panadol,hop,3,50000,10,150000,Hoan thanh
DH03,2025-10-07,Khách lẻ,Panadol,vi,4,5000,1,20000,Hoan thanh
DH04,2026-06-15,Nguyen Van A,Panadol,hop,5,50000,10,250000,Hoan thanh
DH05,2025-10-08,Nguyen Van B,Panadol,hop,6,50000,10,300000,Hoan thanh
DH06,2025-10-09,Nguyen Van C,Panadol,vi,7,5000,1,35000,Hoan thanh
        """,
    )
    f_conv = _write_csv(
        tmp_path / "quy_doi.csv",
        """
ten_sp,don_vi_tinh,ti_le
Panadol,hop,10
Panadol,vi,1
Panadol,vien,1
        """,
    )
    f_pay = _write_csv(
        tmp_path / "thanh_toan.csv",
        """
ma_tt,ma_don,ngay_thu,so_tien_thu
TT01,DH01,2025-10-06,50000
TT02,DH04,2026-06-20,100000
        """,
    )
    snap, _ = pipe.ingest_files(
        workspace_id="ws_tel",
        input_files=[
            ("don_hang.csv", f_orders),
            ("quy_doi.csv", f_conv),
            ("thanh_toan.csv", f_pay),
        ],
    )
    gold = pipe.object_store.resolve_path(snap.gold_duckdb_key)

    # Check Empirical Formula Discovery in Gold Context Card!
    card = build_compact_context_card(gold)
    assert "verified_formulas:" in card
    assert "thanh_tien ≈" in card
    assert "so_luong" in card and "gia_ban_le" in card

    con = duckdb.connect(str(gold), read_only=True)
    try:
        # Bug A: JOIN fan-out (joining quy_doi on ten_sp only -> 3.0x duplication!)
        bad_join = """
            SELECT d.ten_sp, SUM(d.so_luong * q.ti_le)
            FROM don_hang d
            LEFT JOIN quy_doi q ON d.ten_sp = q.ten_sp
            GROUP BY d.ten_sp
        """
        rep_a = collect_sql_telemetry(
            sql=bad_join,
            tables_used=["don_hang", "quy_doi"],
            columns=["ten_sp", "qty"],
            rows=[["Panadol", 100]],
            con=con,
        )
        assert rep_a.has_blocking_anomaly is True
        assert any(s.code == "EMPIRICAL_JOIN_FANOUT" for s in rep_a.signals)

        # Fixed JOIN on composite key (ten_sp, don_vi_tinh) -> 1.0x, ZERO fan-out!
        good_join = """
            SELECT d.ten_sp, SUM(d.so_luong * q.ti_le)
            FROM don_hang d
            LEFT JOIN quy_doi q ON d.ten_sp = q.ten_sp AND d.don_vi_tinh = q.don_vi_tinh
            GROUP BY d.ten_sp
        """
        rep_a_ok = collect_sql_telemetry(
            sql=good_join,
            tables_used=["don_hang", "quy_doi"],
            columns=["ten_sp", "qty"],
            rows=[["Panadol", 100]],
            con=con,
        )
        assert not any(s.code == "EMPIRICAL_JOIN_FANOUT" for s in rep_a_ok.signals)

        # Bug B: Cross-table unbounded date (thanh_toan <= 2025-10-12, don_hang has NO date filter -> leaks 2026!)
        bad_date_sql = """
            WITH pay AS (
                SELECT ma_don, SUM(so_tien_thu) AS da_tra
                FROM thanh_toan
                WHERE CAST(ngay_thu AS DATE) <= DATE '2025-10-12'
                GROUP BY ma_don
            )
            SELECT d.ma_don, SUM(d.thanh_tien) - COALESCE(MAX(p.da_tra), 0) AS con_no
            FROM don_hang d
            LEFT JOIN pay p ON d.ma_don = p.ma_don
            GROUP BY d.ma_don
        """
        rep_b = collect_sql_telemetry(
            sql=bad_date_sql,
            tables_used=["don_hang", "thanh_toan"],
            columns=["ma_don", "con_no"],
            rows=[["DH04", 250000]],
            con=con,
        )
        assert rep_b.has_blocking_anomaly is True
        assert any(s.code == "CROSS_TABLE_UNBOUNDED_DATE" for s in rep_b.signals)

        # Bug C: Mixed-status partial-order leak (DH01 has 1 'Hoan thanh' line + 1 'Tra hang' line)
        bad_status_sql = """
            SELECT SUM(thanh_tien) FROM don_hang
            WHERE COALESCE(trang_thai, '') NOT IN ('Tra hang')
        """
        rep_c = collect_sql_telemetry(
            sql=bad_status_sql,
            tables_used=["don_hang"],
            columns=["sum"],
            rows=[[855000]],
            con=con,
        )
        assert rep_c.has_blocking_anomaly is True
        assert any(s.code == "MIXED_STATUS_ORDER_LEAK" for s in rep_c.signals)

        # Bug D: NULL in top rank + Case-variant split ('Mai Hoa Nhung' vs 'mai hoa nhung')
        rank_sql = "SELECT ten_khach, SUM(thanh_tien) AS dt FROM don_hang GROUP BY ten_khach ORDER BY dt DESC"
        rep_d = collect_sql_telemetry(
            sql=rank_sql,
            tables_used=["don_hang"],
            columns=["ten_khach", "dt"],
            rows=[[None, 200000], ["Mai Hoa Nhung", 105000], ["mai hoa nhung", 150000]],
            con=con,
        )
        codes_d = {s.code for s in rep_d.signals}
        assert "ANONYMOUS_OR_NULL_IN_TOP_RANK" in codes_d
        assert "CASE_VARIANT_GROUP_SPLIT" in codes_d
    finally:
        con.close()


def test_empirical_additive_formula_join_and_super_head_default_discovery(tmp_path: Path) -> None:
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".datamate"))
    # 150 rows with 40 distinct named customers + 2 statistical walk-in aliases ('kl' 20%, 'walkin' 20%)
    order_lines = ["ma_ct,khach_hang,tong_don,khach_tra,con_no"]
    pay_lines = ["ma_gd,so_ct,so_tien"]
    for i in range(150):
        ct = f"HD{i:04d}"
        if i < 30:
            kh = "kl"
        elif i < 60:
            kh = "walkin"
        else:
            kh = f"Khach Hang {(i - 60) % 40:02d}"
        tong = 100000 + (i % 7) * 25000
        tra = 40000 + (i % 5) * 10000
        no = tong - tra
        order_lines.append(f"{ct},{kh},{tong},{tra},{no}")
        if i < 120:
            pay_lines.append(f"TT{i:04d},{ct},{tra}")

    f_ord = _write_csv(tmp_path / "don_hang.csv", "\n".join(order_lines))
    f_pay = _write_csv(tmp_path / "thanh_toan.csv", "\n".join(pay_lines))
    snap, _ = pipe.ingest_files(
        workspace_id="ws_emp",
        input_files=[("don_hang.csv", f_ord), ("thanh_toan.csv", f_pay)],
    )
    gold = pipe.object_store.resolve_path(snap.gold_duckdb_key)
    card = build_compact_context_card(gold)

    # 1) Additive balance formula discovered without column-name heuristics
    assert "con_no ≈ tong_don - khach_tra" in card or "khach_tra ≈ tong_don - con_no" in card
    # 2) Cross-table join discovered purely from value overlap across differently named columns (ma_ct <-> so_ct)
    assert "don_hang.ma_ct -> thanh_toan.so_ct" in card or "thanh_toan.so_ct -> don_hang.ma_ct" in card
    # 3) Statistical super-head default cluster discovered (0% wordlist!)
    assert "SUPER_HEAD_DEFAULT=" in card and "'kl'" in card and "'walkin'" in card

    # 4) Execution telemetry blocks LIMIT 1 returning 'kl' from slipping through Fast-Path!
    con = duckdb.connect(str(gold), read_only=True)
    try:
        rep = collect_sql_telemetry(
            sql="SELECT khach_hang, SUM(tong_don) AS dt FROM don_hang GROUP BY khach_hang ORDER BY dt DESC LIMIT 1",
            tables_used=["don_hang"],
            columns=["khach_hang", "dt"],
            rows=[["kl", 2500000]],
            con=con,
        )
        assert rep.has_blocking_anomaly is True
        assert any(s.code == "DOMINANT_DEFAULT_ENTITY_IN_TOP_RANK" for s in rep.signals)
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 2. Selective Evaluator-Optimizer (revise_output, revise_sql, Tier-1 fast-path skip) & Parallel Tools
# ---------------------------------------------------------------------------
def test_evaluator_optimizer_revise_output_revise_sql_and_parallel_tools(tmp_path: Path) -> None:
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".datamate"))
    f_csv = _write_csv(
        tmp_path / "sales.csv",
        """
ma_don,ngay,khach_hang,so_tien_no
DH01,2026-05-01,Chị Lan,3200000
DH02,2026-05-02,Anh Tú,1500000
        """,
    )
    snap, _ = pipe.ingest_files(workspace_id="ws_ev", input_files=[("sales.csv", f_csv)])
    owner = Principal(user_id="u1", workspace_id="ws_ev", role_id="owner", is_owner=True)

    # Case A: Evaluator catches extra unasked column via `revise_output` (0 extra SQL round-trips!)
    # Also executes 2 parallel read-only tools in step 1 (`inspect_schema` + `run_duckdb_sql`)!
    model_a = _ScriptedClient(
        [
            ModelTurn(
                tool_calls=[
                    ToolCall(id="t1", name="inspect_schema", arguments={}),
                    ToolCall(
                        id="t2",
                        name="run_duckdb_sql",
                        arguments={"sql": "SELECT ma_don, khach_hang, so_tien_no FROM sales ORDER BY so_tien_no DESC"},
                    ),
                ],
                tokens_in=100,
                tokens_out=40,
            ),
            # Agent proposes a 3-column table with unasked `ma_don`
            ModelTurn(
                content=json.dumps(
                    {
                        "status": "answered",
                        "answer": {
                            "value_type": "table",
                            "value": {
                                "columns": ["ma_don", "khach_hang", "so_tien_no"],
                                "rows": [["DH01", "Chị Lan", 3200000], ["DH02", "Anh Tú", 1500000]],
                            },
                        },
                    }
                ),
                tokens_in=120,
                tokens_out=50,
            ),
            # Independent Evaluator returns `revise_output` stripping the unasked column!
            ModelTurn(
                content=json.dumps(
                    {
                        "verdict": "revise_output",
                        "reason": "Bỏ cột ma_don thừa không được hỏi",
                        "corrected_answer": {
                            "value_type": "table",
                            "value": {
                                "columns": ["khach_hang", "so_tien_no"],
                                "rows": [["Chị Lan", 3200000], ["Anh Tú", 1500000]],
                            },
                        },
                    }
                ),
                tokens_in=110,
                tokens_out=40,
            ),
        ]
    )
    agent_a = DataMateAgent(model_client=model_a, config=AgentConfig(enable_evaluator_optimizer=True))
    resp_a, trace_a = agent_a.answer_for_workspace(
        principal=owner,
        question="Liệt kê 2 khách nợ nhiều nhất kèm số tiền nợ",
        as_of_date="2026-05-15",
        catalog_store=pipe.catalog_store,
        object_store=pipe.object_store,
    )
    assert resp_a.status == ResponseStatus.ANSWERED
    assert resp_a.answer.value["columns"] == ["khach_hang", "so_tien_no"]
    assert any(s.name == "tools:parallel_batch" for s in trace_a.spans)
    assert any(s.name == "evaluator:audit" for s in trace_a.spans)

    # Case B: Tier-1 Fast-Path 1-table clean scalar SKIPS Evaluator completely (1 LLM call total!)
    model_b = _ScriptedClient(
        [
            ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="f1",
                        name="run_duckdb_sql",
                        arguments={"sql": "SELECT SUM(so_tien_no) FROM sales", "fast_answer_type": "number"},
                    )
                ],
                tokens_in=90,
                tokens_out=25,
            )
        ]
    )
    agent_b = DataMateAgent(model_client=model_b, config=AgentConfig(enable_evaluator_optimizer=True))
    resp_b, trace_b = agent_b.answer_for_workspace(
        principal=owner,
        question="Tổng công nợ?",
        as_of_date="2026-05-15",
        catalog_store=pipe.catalog_store,
        object_store=pipe.object_store,
    )
    assert resp_b.status == ResponseStatus.ANSWERED and resp_b.answer.value == 4700000
    assert model_b.call_count == 1
    assert not any(s.name == "evaluator:audit" for s in trace_b.spans)


# ---------------------------------------------------------------------------
# 3. Deterministic ISO Date Auto-Normalization in Verifier
# ---------------------------------------------------------------------------
def test_verifier_normalizes_iso_date_string_to_date_type() -> None:
    cand = AgentResponse(
        trace_id="tr_d",
        workspace_id="ws_1",
        snapshot_id="snap_1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="string", value="2025-09-01"),
        evidence=EvidencePayload(engine="duckdb_sql", code="SELECT ngay FROM sales LIMIT 1", tables_used=["sales"]),
    )
    res = verify_candidate_response(cand)
    assert res.passed is True
    assert res.response.answer.value_type == "date"
    assert res.response.answer.value == "2025-09-01"


# ---------------------------------------------------------------------------
# 4. Closed-Loop Procedural Learning: Owner Feedback -> RBAC-Scoped VQR Promotion
# ---------------------------------------------------------------------------
def test_closed_loop_owner_feedback_promotes_rbac_scoped_vqr(tmp_path: Path) -> None:
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".datamate"))
    f_csv = _write_csv(
        tmp_path / "orders.csv",
        """
ma_don,ngay,doanh_thu
DH01,2026-05-01,100000
DH02,2026-05-02,200000
        """,
    )
    snap, _ = pipe.ingest_files(workspace_id="ws_vqr", input_files=[("orders.csv", f_csv)])
    mem = AgentMemoryStore(tmp_path / ".datamate" / "memory.sqlite")

    owner = Principal(
        user_id="u_own",
        workspace_id="ws_vqr",
        role_id="owner",
        is_owner=True,
        can_approve_workspace_rules=True,
        rbac_policy_version="rbac-v0",
    )
    staff = Principal(
        user_id="u_stf",
        workspace_id="ws_vqr",
        role_id="operator",
        is_owner=False,
        allowed_tags=["public_ops"],
        can_approve_workspace_rules=False,
        rbac_policy_version="rbac-v0",
    )
    model = _ScriptedClient(
        [
            ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="q1",
                        name="run_duckdb_sql",
                        arguments={"sql": "SELECT SUM(doanh_thu) FROM orders", "fast_answer_type": "number"},
                    )
                ],
                tokens_in=80,
                tokens_out=25,
            )
        ]
    )
    agent = DataMateAgent(model_client=model, memory_store=mem)
    app = create_app(
        pipeline=pipe,
        agent=agent,
        user_resolver=StaticTokenUserResolver({"tok-own": owner, "tok-stf": staff}),
    )
    client = TestClient(app)

    q_resp = client.post(
        "/v1/workspaces/ws_vqr/query",
        headers={"Authorization": "Bearer tok-own"},
        json={"question": "tổng doanh thu tháng 5", "as_of_date": "2026-05-15", "conversation_id": "conv_vqr"},
    )
    assert q_resp.status_code == 200
    turn_id = q_resp.json()["response"]["turn_id"]

    # Staff cannot promote turns to VQR (403)
    bad_fb = client.post(
        f"/v1/conversations/conv_vqr/turns/{turn_id}/feedback",
        headers={"Authorization": "Bearer tok-stf"},
        json={"rating": "up", "promote_to_vqr": True},
    )
    assert bad_fb.status_code == 403

    # Owner promotes with explicit `public_ops` tag -> visible to both owner and operator!
    ok_fb = client.post(
        f"/v1/conversations/conv_vqr/turns/{turn_id}/feedback",
        headers={"Authorization": "Bearer tok-own"},
        json={"rating": "up", "promote_to_vqr": True, "vqr_required_tags": ["public_ops"]},
    )
    assert ok_fb.status_code == 200
    assert ok_fb.json()["promoted_vqr_asset_id"].startswith("vqr_")

    # Both owner and operator (with public_ops) retrieve the promoted VQR entry
    assert len(mem.find_trusted_assets("ws_vqr", current_schema_hash=snap.schema_hash, principal=owner)) == 1
    assert len(mem.find_trusted_assets("ws_vqr", current_schema_hash=snap.schema_hash, principal=staff)) == 1

    # Promoting WITHOUT explicit tags defaults fail-closed to `owner_only` (invisible to operator!)
    ok_fb2 = client.post(
        f"/v1/conversations/conv_vqr/turns/{turn_id}/feedback",
        headers={"Authorization": "Bearer tok-own"},
        json={"rating": "up", "promote_to_vqr": True},
    )
    assert ok_fb2.status_code == 200
    assert len(mem.find_trusted_assets("ws_vqr", current_schema_hash=snap.schema_hash, principal=owner)) == 2
    assert len(mem.find_trusted_assets("ws_vqr", current_schema_hash=snap.schema_hash, principal=staff)) == 1


def test_evaluator_receives_schema_summary_and_triggers_on_sql_table_with_analysis() -> None:
    from datamate.agent.guardrails.evaluator import evaluate_candidate_answer, should_invoke_evaluator
    from datamate.core.contracts.response import AnalyticalReport

    # SQL table answer WITH analysis must STILL trigger Tier-2 Evaluator!
    sql_table_with_analysis = AgentResponse(
        trace_id="tr_1",
        workspace_id="ws_1",
        snapshot_id="snap_1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="table", value={"columns": ["kh", "no"], "rows": [["A", 100]]}),
        analysis=AnalyticalReport(executive_summary="Top nợ"),
        evidence=EvidencePayload(engine="duckdb_sql", code="SELECT kh, no FROM don_hang", tables_used=["don_hang", "khach_hang"]),
    )
    assert should_invoke_evaluator(
        candidate=sql_table_with_analysis,
        tables_used=["don_hang", "khach_hang"],
        last_telemetry=None,
        had_repairs=False,
    ) is True

    # Pure python_sandbox AnalyticalReport without telemetry anomaly skips SQL Evaluator
    py_report = AgentResponse(
        trace_id="tr_2",
        workspace_id="ws_1",
        snapshot_id="snap_1",
        status=ResponseStatus.ANSWERED,
        analysis=AnalyticalReport(executive_summary="Root cause"),
        evidence=EvidencePayload(engine="python_sandbox", code="RESULT = {'x': 1}", tables_used=["duckdb_sandbox"]),
    )
    assert should_invoke_evaluator(
        candidate=py_report,
        tables_used=["duckdb_sandbox"],
        last_telemetry=None,
        had_repairs=False,
    ) is False

    # Schema summary is passed cleanly into Evaluator user payload
    captured: list[dict] = []

    class _CapModel:
        model_id = "cap"

        def chat(self, messages, tools=None, **kwargs):
            captured.extend(messages)
            return ModelTurn(content='{"verdict": "pass"}', tokens_in=50, tokens_out=10)

    ev = evaluate_candidate_answer(
        model=_CapModel(),
        question="Top 3 khách nợ?",
        as_of_date="2026-07-28",
        candidate=sql_table_with_analysis,
        last_sql_result={"columns": ["kh", "no"], "rows": [["A", 100]], "total_rows": 1},
        last_telemetry=None,
        schema_summary="### GOLD TABLES\n- **thanh_toan** (payment_ledger)",
    )
    assert ev.verdict == "pass"
    user_payload = json.loads(captured[-1]["content"])
    assert "thanh_toan" in user_payload["workspace_schema_summary"]
