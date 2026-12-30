"""E2E tests for regex-free Agent Intelligence: Gold Capabilities, Trigram Entity/Asset Retrieval, Schema SQL Critic, Checkpoints, Cache."""

from __future__ import annotations

import json
from pathlib import Path

from datamate.agent.context.recipes import retrieve_trusted_assets_context
from datamate.agent.guardrails.sql_critic import audit_sql_semantics
from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.agent.orchestrator.triage import load_workspace_capabilities
from datamate.agent.tools.registry import WorkspaceToolBelt
from datamate.core.config import DataMateConfig
from datamate.core.contracts.response import ResponseStatus
from datamate.infra.llm.client import MockModelClient, ModelTurn, ToolCall
from datamate.infra.memory.store import (
    AgentMemoryStore,
    TrustedAsset,
    WorkspaceOpenQuestion,
    WorkspaceProfile,
)
from datamate.infra.observability.metrics import MetricsRegistry
from datamate.ingestion.pipeline import IngestPipeline


def _ingest_dup_workspace(tmp_path: Path):
    up = tmp_path / "shop_dup"
    up.mkdir()
    # Includes: 1 exact duplicate row within HD01, 1 cancelled order HD02, and 1 future row 10/05/2025 (> as_of 05/05)
    (up / "ChiTietHoaDon.csv").write_text(
        "MaHoaDon,NgayLap,TrangThai,TenHang,SoLuong,ThanhTien\n"
        "HD01,01/05/2025,Hoàn thành,Cà phê sữa,2,70000\n"
        "HD01,01/05/2025,Hoàn thành,Cà phê sữa,2,70000\n"
        "HD02,02/05/2025,Huỷ,Cà phê sữa,3,105000\n"
        "HD03,10/05/2025,Hoàn thành,Trà đào,1,40000\n",
        encoding="utf-8-sig",
    )
    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipe = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipe.ingest_directory(workspace_id="ws_intel", directory=up)
    gold_path = pipe.object_store.resolve_path(manifest.gold_duckdb_key)
    sem_yaml = pipe.object_store.get_bytes(manifest.semantic_model_key).decode("utf-8")
    return manifest, gold_path, sem_yaml


def test_schema_driven_capabilities_and_no_regex_false_refusal(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_dup_workspace(tmp_path)
    caps = load_workspace_capabilities(gold_path)
    assert caps.table_count == 1
    assert caps.has_dedup_views is True
    assert "MISSING_CUSTOMER_ADDRESS" in caps.guardrails

    # Questions with 'bình quân' or 'tính đến' go straight to the LLM (never falsely blocked by regex!)
    turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c1",
                    name="run_duckdb_sql",
                    arguments={"sql": "SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don WHERE ngay_lap <= '2025-05-05'"},
                )
            ]
        ),
        ModelTurn(content=json.dumps({"status": "answered", "answer": {"value_type": "number", "value": 70000}})),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns))
    resp, trace = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_no_regex",
        question="Tính đến hết ngày 05/05/2025, giá bình quân bán ra là bao nhiêu?",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
    )
    assert resp.status == ResponseStatus.ANSWERED
    assert trace.llm_calls == 2
    # UNFILTERED_STATUS_ALERT is warning-only and must not trigger adaptive thinking on the next turn.
    llm_spans = [span for span in trace.spans if span.kind == "llm"]
    assert [span.attributes.get("thinking") for span in llm_spans] == [False, False]


def test_trigram_entity_resolution_handles_typos_without_telex_regex(tmp_path: Path):
    up = tmp_path / "shop_trigram"
    up.mkdir()
    (up / "HoaDon.csv").write_text(
        "MaHoaDon,NgayLap,TrangThai,KenhBan,ThanhTien\n"
        "HD1,01/05/2025,Hoàn thành,Điện thoại,50000\n"
        "HD2,02/05/2025,Hoàn thành,Tại quầy,100000\n",
        encoding="utf-8-sig",
    )
    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipe = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipe.ingest_directory(workspace_id="ws_tri", directory=up)
    gold_path = pipe.object_store.resolve_path(manifest.gold_duckdb_key)
    sem_yaml = pipe.object_store.get_bytes(manifest.semantic_model_key).decode("utf-8")

    # Pure char-trigram + SequenceMatcher resolves 'ddieenj thoại' -> 'Điện thoại' with zero Telex rules
    belt = WorkspaceToolBelt(gold_duckdb_path=gold_path, as_of_date="2025-05-10")
    res = belt.dispatch("resolve_entity", {"query": "ddieenj thoại"})
    assert res["ok"] is True
    assert any(m["raw_value"] == "Điện thoại" for m in res["matches"])

    # Numeric string "50,000" returned by LLM auto-coerces cleanly to int 50000
    turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c1",
                    name="run_duckdb_sql",
                    arguments={"sql": "SELECT SUM(thanh_tien) FROM hoa_don WHERE kenh_ban='Điện thoại'"},
                )
            ]
        ),
        ModelTurn(
            content=json.dumps({"status": "answered", "answer": {"value_type": "number", "value": "50,000"}})
        ),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns))
    resp, _ = agent.answer_question(
        workspace_id="ws_tri",
        snapshot_id=manifest.snapshot_id,
        question_id="q_coerce",
        question="doanh thu kenh dien thoai",
        as_of_date="2025-05-10",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
    )
    assert resp.status == ResponseStatus.ANSWERED
    assert resp.answer.value == 50000 and isinstance(resp.answer.value, int)


def test_schema_driven_sql_critic_catches_dedup_and_asof_invariants(tmp_path: Path):
    _, gold_path, _ = _ingest_dup_workspace(tmp_path)

    # Bad SQL: raw table (ignores _dm_dedup), no as_of_date filter (future 2025-05-10 exists!)
    bad = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM chi_tiet_hoa_don",
        tables_used=["chi_tiet_hoa_don"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    codes = {i.code for i in bad.issues}
    assert bad.passed is False
    assert "MISSING_DEDUP_VIEW" in codes
    assert "MISSING_AS_OF_DATE_FILTER" in codes

    # Bad SQL: future date upper bound (<= '2025-05-31' when as_of_date = '2025-05-05')
    future_bad = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don WHERE ngay_lap BETWEEN DATE '2025-05-01' AND DATE '2025-05-31'",
        tables_used=["_dm_dedup_chi_tiet_hoa_don"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert future_bad.passed is False
    assert "FUTURE_DATE_UPPER_BOUND" in {i.code for i in future_bad.issues}

    # Clean SQL without status filter: passes blocking checks, emits non-blocking UNFILTERED_STATUS_ALERT
    good = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don WHERE ngay_lap <= '2025-05-05'",
        tables_used=["_dm_dedup_chi_tiet_hoa_don"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert good.passed is True
    assert "UNFILTERED_STATUS_ALERT" in {i.code for i in good.issues}

    # Fully clean SQL with status filter: zero issues
    perfect = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don WHERE ngay_lap <= '2025-05-05' AND COALESCE(trang_thai, '') NOT IN ('Huỷ')",
        tables_used=["_dm_dedup_chi_tiet_hoa_don"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert perfect.passed is True
    assert perfect.issues == []


def test_memory_trigram_trusted_assets_checkpoints_and_query_cache(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_dup_workspace(tmp_path)
    mem = AgentMemoryStore(tmp_path / "memory.sqlite")

    mem.save_profile(WorkspaceProfile(workspace_id="ws_intel", business_rules=["Bỏ đơn huỷ"]))
    assert mem.get_profile("ws_intel") is not None

    mem.save_trusted_asset(
        TrustedAsset(
            asset_id="ta_rev_1",
            workspace_id="ws_intel",
            schema_hash=manifest.schema_hash,
            domain="general",
            question_pattern="tổng doanh thu đến hôm nay",
            verified_sql="SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don WHERE trang_thai='Hoàn thành' AND ngay_lap <= :as_of",
        )
    )
    found = mem.find_trusted_assets("ws_intel", None, current_schema_hash=manifest.schema_hash)
    assert len(found) == 1
    rec_text = retrieve_trusted_assets_context("doanh thu den hom nay la bao nhieu", found)
    assert "TRUSTED QUERIES" in rec_text

    # Schema drift invalidates stale Trusted Assets
    stale_cnt = mem.flag_assets_stale_on_drift("ws_intel", new_schema_hash="new_hash_999")
    assert stale_cnt == 1
    assert mem.find_trusted_assets("ws_intel") == []

    # Full run with checkpoints + Query Cache hit on repeat
    turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c1",
                    name="run_duckdb_sql",
                    arguments={
                        "sql": (
                            "SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don "
                            "WHERE trang_thai = 'Hoàn thành' AND ngay_lap <= '2025-05-05'"
                        )
                    },
                )
            ],
            tokens_in=600,
            tokens_out=50,
        ),
        ModelTurn(
            content=json.dumps({"status": "answered", "answer": {"value_type": "number", "value": 70000, "unit": "VND"}}),
            tokens_in=700,
            tokens_out=40,
        ),
    ]
    agent = DataMateAgent(model_client=MockModelClient(turns), memory_store=mem)
    r1, t1 = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_cache_1",
        question="Doanh thu đến hôm nay là bao nhiêu?",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-10",
    )
    assert r1.status == ResponseStatus.ANSWERED
    assert r1.answer.value == 70000
    assert t1.llm_calls == 2

    ckpts = mem.load_checkpoints(t1.trace_id)
    assert [c.stage for c in ckpts] == ["context_loaded", "tool_executed", "verified"]

    # Repeat accentless question -> instant Query Cache hit (0 LLM calls!)
    r2, t2 = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_cache_2",
        question="doanh thu den hom nay la bao nhieu",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-10",
    )
    assert r2.status == ResponseStatus.ANSWERED
    assert r2.answer.value == 70000
    assert t2.llm_calls == 0


def test_workspace_semantic_contract_clarifies_then_approves_once(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_dup_workspace(tmp_path)
    mem = AgentMemoryStore(tmp_path / "semantic.sqlite")
    agent = DataMateAgent(model_client=MockModelClient([]), memory_store=mem)
    draft = WorkspaceProfile(
        workspace_id="ws_intel",
        schema_hash=manifest.schema_hash,
        status="draft",
        business_rules=["DRAFT_RULE_KHONG_DUOC_TU_DONG_APPROVE"],
        open_questions=[
            WorkspaceOpenQuestion(
                question_id="ranking_metric",
                question="'Bán chạy nhất' được tính theo đại lượng nào?",
                options=["quantity_base_unit", "revenue"],
                topics=["bán chạy", "xếp hạng sản phẩm"],
            )
        ],
    )
    saved = agent.upsert_semantic_contract(draft)
    assert saved.profile_version == "wp-v1"

    captured: dict[str, str] = {}

    def clarify_turn(messages, step):
        captured["draft_system"] = messages[0]["content"]
        return ModelTurn(
            content=json.dumps(
                {
                    "status": "clarification_required",
                    "clarification": {
                        "reason": "Cần định nghĩa bán chạy trước khi tính.",
                        "options": ["quantity_base_unit", "revenue"],
                    },
                }
            )
        )

    agent.model = MockModelClient(clarify_turn)
    clarified, trace = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_semantic_clarify",
        question="tháng này hàng nào chạy nhất",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        schema_hash=manifest.schema_hash,
    )
    assert clarified.status == ResponseStatus.CLARIFICATION_REQUIRED
    assert clarified.clarification is not None
    assert clarified.clarification.options == ["quantity_base_unit", "revenue"]
    assert trace.llm_calls == 1
    assert trace.tool_calls == 0
    assert "### OPEN SEMANTIC QUESTIONS" in captured["draft_system"]
    assert "DRAFT_RULE_KHONG_DUOC_TU_DONG_APPROVE" not in captured["draft_system"]

    resolved = agent.resolve_semantic_question(
        workspace_id="ws_intel",
        schema_hash=manifest.schema_hash,
        question_id="ranking_metric",
        answer_rule="Bán chạy xếp theo số lượng quy về đơn vị cơ bản, không theo doanh thu.",
    )
    assert resolved.status == "approved"
    assert resolved.profile_version == "wp-v2"
    assert resolved.open_questions == []
    assert "DRAFT_RULE_KHONG_DUOC_TU_DONG_APPROVE" not in resolved.business_rules
    assert [p.profile_version for p in mem.list_profile_versions("ws_intel")] == ["wp-v1", "wp-v2"]
    assert mem.get_profile("ws_intel", current_schema_hash="different_schema") is None

    def approved_turn(messages, step):
        if step == 0:
            captured["approved_system"] = messages[0]["content"]
            return ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="semantic_sql",
                        name="run_duckdb_sql",
                        arguments={
                            "sql": (
                                "SELECT ten_hang, SUM(so_luong) AS base_qty "
                                "FROM _dm_dedup_chi_tiet_hoa_don "
                                "WHERE ngay_lap <= '2025-05-05' "
                                "GROUP BY ten_hang ORDER BY base_qty DESC LIMIT 1"
                            )
                        },
                    )
                ]
            )
        return ModelTurn(
            content=json.dumps(
                {"status": "answered", "answer": {"value_type": "string", "value": "Cà phê sữa"}}
            )
        )

    agent.model = MockModelClient(approved_turn)
    answered, _ = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_semantic_answered",
        question="tháng này hàng nào chạy nhất",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        schema_hash=manifest.schema_hash,
    )
    assert answered.status == ResponseStatus.ANSWERED
    assert answered.versions.profile_version == "wp-v2"
    assert "số lượng quy về đơn vị cơ bản" in captured["approved_system"]
    assert "### OPEN SEMANTIC QUESTIONS" not in captured["approved_system"]
    assert "DRAFT_RULE_KHONG_DUOC_TU_DONG_APPROVE" not in captured["approved_system"]


def test_semantic_preflight_clear_allows_irrelevant_open_question(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_dup_workspace(tmp_path)
    mem = AgentMemoryStore(tmp_path / "semantic_clear.sqlite")
    agent = DataMateAgent(model_client=MockModelClient([]), memory_store=mem)
    agent.upsert_semantic_contract(
        WorkspaceProfile(
            workspace_id="ws_intel",
            schema_hash=manifest.schema_hash,
            status="draft",
            open_questions=[
                WorkspaceOpenQuestion(
                    question_id="ranking_metric",
                    question="'Bán chạy nhất' được tính theo đại lượng nào?",
                    options=["quantity_base_unit", "revenue"],
                    topics=["xếp hạng sản phẩm"],
                )
            ],
        )
    )
    systems: list[str] = []

    def turns(messages, step):
        systems.append(messages[0]["content"])
        if step == 0:
            return ModelTurn(content='{"status":"semantic_clear"}')
        if step == 1:
            return ModelTurn(
                tool_calls=[
                    ToolCall(
                        id="after_clear_sql",
                        name="run_duckdb_sql",
                        arguments={
                            "sql": (
                                "SELECT SUM(thanh_tien) FROM _dm_dedup_chi_tiet_hoa_don "
                                "WHERE ngay_lap <= '2025-05-05' AND trang_thai = 'Hoàn thành'"
                            )
                        },
                    )
                ]
            )
        return ModelTurn(
            content=json.dumps(
                {"status": "answered", "answer": {"value_type": "number", "value": 70000}}
            )
        )

    agent.model = MockModelClient(turns)
    response, trace = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_semantic_clear",
        question="doanh thu đến hôm nay là bao nhiêu",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        schema_hash=manifest.schema_hash,
    )

    assert response.status == ResponseStatus.ANSWERED
    assert trace.llm_calls == 3
    assert trace.tool_calls == 1
    assert "### OPEN SEMANTIC QUESTIONS" in systems[0]
    assert "### OPEN SEMANTIC QUESTIONS" not in systems[1]


def test_empirical_per_order_vs_per_line_scope_and_critic_guard(tmp_path: Path):
    from datamate.agent.context.builder import build_compact_context_card

    up = tmp_path / "shop_scope"
    up.mkdir()
    # Multi-line orders where TongDon repeats identically per order (PER_ORDER) while ThanhTien varies per line (PER_LINE)
    rows = [
        "MaDonHang,NgayLap,TrangThai,TenHang,SoLuong,ThanhTien,TongDon",
        "DH01,01/05/2025,Hoàn thành,Hàng A,1,10000,35000",
        "DH01,01/05/2025,Hoàn thành,Hàng B,2,25000,35000",
        "DH02,02/05/2025,Hoàn thành,Hàng A,3,30000,90000",
        "DH02,02/05/2025,Hoàn thành,Hàng C,4,60000,90000",
        "DH03,03/05/2025,Hoàn thành,Hàng B,5,55000,125000",
        "DH03,03/05/2025,Hoàn thành,Hàng D,6,70000,125000",
        "DH04,04/05/2025,Hoàn thành,Hàng C,7,80000,200000",
        "DH04,04/05/2025,Hoàn thành,Hàng E,8,120000,200000",
        "DH05,05/05/2025,Hoàn thành,Hàng A,2,20000,65000",
        "DH05,05/05/2025,Hoàn thành,Hàng D,3,45000,65000",
        "DH06,06/05/2025,Hoàn thành,Hàng B,4,40000,150000",
        "DH06,06/05/2025,Hoàn thành,Hàng E,5,110000,150000",
    ]
    (up / "ChiTietBanHang.csv").write_text("\n".join(rows) + "\n", encoding="utf-8-sig")

    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipe = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipe.ingest_directory(workspace_id="ws_scope", directory=up)
    gold_path = pipe.object_store.resolve_path(manifest.gold_duckdb_key)

    card = build_compact_context_card(gold_path)
    assert "PER_ORDER" in card and "tong_don" in card
    assert "PER_LINE" in card and "thanh_tien" in card

    # Direct SUM(tong_don) over line table MUST be blocked!
    bad = audit_sql_semantics(
        sql="SELECT SUM(tong_don) FROM chi_tiet_ban_hang WHERE ngay_lap <= DATE '2025-05-06' AND trang_thai = 'Hoàn thành'",
        tables_used=["chi_tiet_ban_hang"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-06",
    )
    assert bad.passed is False
    assert "SUM_OF_PER_ORDER_COLUMN" in {i.code for i in bad.issues}

    # Direct SUM(thanh_tien) (PER_LINE) is allowed!
    good_line = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM chi_tiet_ban_hang WHERE ngay_lap <= DATE '2025-05-06' AND trang_thai = 'Hoàn thành'",
        tables_used=["chi_tiet_ban_hang"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-06",
    )
    assert good_line.passed is True

    # CTE-deduped SUM(tong_don) is allowed!
    good_cte = audit_sql_semantics(
        sql="WITH d AS (SELECT DISTINCT ma_don_hang, tong_don FROM chi_tiet_ban_hang WHERE ngay_lap <= DATE '2025-05-06') SELECT SUM(tong_don) FROM d",
        tables_used=["chi_tiet_ban_hang"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-06",
    )
    assert good_cte.passed is True


def test_timestamp_boundary_truncation_critic_guard(tmp_path: Path):
    up = tmp_path / "shop_ts"
    up.mkdir()
    (up / "GiaoDich.csv").write_text(
        "MaGD,ThoiGian,ThanhTien\n"
        "GD1,2025-05-01 09:15:00,50000\n"
        "GD2,2025-05-05 14:30:00,80000\n",
        encoding="utf-8-sig",
    )
    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipe = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipe.ingest_directory(workspace_id="ws_ts", directory=up)
    gold_path = pipe.object_store.resolve_path(manifest.gold_duckdb_key)

    # Bare timestamp <= '2025-05-05' drops 14:30:00 row -> MUST be blocked!
    bad_lte = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM giao_dich WHERE thoi_gian <= '2025-05-05'",
        tables_used=["giao_dich"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert bad_lte.passed is False
    assert "TIMESTAMP_BOUNDARY_TRUNCATION" in {i.code for i in bad_lte.issues}

    bad_between = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM giao_dich WHERE thoi_gian BETWEEN '2025-05-01' AND '2025-05-05'",
        tables_used=["giao_dich"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert bad_between.passed is False
    assert "TIMESTAMP_BOUNDARY_TRUNCATION" in {i.code for i in bad_between.issues}

    # CAST(thoi_gian AS DATE) <= DATE '2025-05-05' is safe -> MUST pass!
    good_cast = audit_sql_semantics(
        sql="SELECT SUM(thanh_tien) FROM giao_dich WHERE CAST(thoi_gian AS DATE) <= DATE '2025-05-05'",
        tables_used=["giao_dich"],
        gold_duckdb_path=gold_path,
        as_of_date="2025-05-05",
    )
    assert good_cast.passed is True


def test_one_call_sql_fast_path_and_unverified_refusal_guard(tmp_path: Path):
    manifest, gold_path, sem_yaml = _ingest_dup_workspace(tmp_path)

    # 1. Clean single-call SQL with final_answer_spec skips Call 2 -> trace.llm_calls == 1!
    fast_turns = [
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c_fast",
                    name="run_duckdb_sql",
                    arguments={
                        "sql": (
                            "SELECT SUM(thanh_tien) AS rev "
                            "FROM _dm_dedup_chi_tiet_hoa_don "
                            "WHERE ngay_lap <= DATE '2025-05-05' AND COALESCE(trang_thai, '') NOT IN ('Huỷ')"
                        ),
                        "fast_answer_type": "number",
                        "fast_answer_unit": "VND",
                    },
                )
            ]
        )
    ]
    agent = DataMateAgent(model_client=MockModelClient(fast_turns))
    resp, trace = agent.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_fast_1call",
        question="Doanh thu đến hôm nay là bao nhiêu?",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-10",
    )
    assert resp.status == ResponseStatus.ANSWERED
    assert resp.answer is not None and resp.answer.value == 70000
    assert trace.llm_calls == 1

    # 2. Premature missing_data refusal without guardrail or SQL gets rejected on turn 1 -> self-repairs to SQL!
    refusal_repair_turns = [
        ModelTurn(
            content=json.dumps(
                {
                    "status": "missing_data",
                    "period": {"start_date": "2025-05-01", "end_date": "2025-05-05"},
                    "missing_data_detail": {"reason": "Không có dữ liệu", "guardrail_code": None},
                }
            )
        ),
        ModelTurn(
            tool_calls=[
                ToolCall(
                    id="c_fix",
                    name="run_duckdb_sql",
                    arguments={
                        "sql": (
                            "SELECT SUM(thanh_tien) AS rev "
                            "FROM _dm_dedup_chi_tiet_hoa_don "
                            "WHERE ngay_lap <= DATE '2025-05-05' AND COALESCE(trang_thai, '') NOT IN ('Huỷ')"
                        ),
                        "fast_answer_type": "number",
                        "fast_answer_unit": "VND",
                    },
                )
            ]
        ),
    ]
    agent2 = DataMateAgent(model_client=MockModelClient(refusal_repair_turns))
    resp2, trace2 = agent2.answer_question(
        workspace_id="ws_intel",
        snapshot_id=manifest.snapshot_id,
        question_id="q_refusal_guard",
        question="Doanh thu tháng 5 đến hôm nay?",
        as_of_date="2025-05-05",
        gold_duckdb_path=gold_path,
        semantic_model_yaml=sem_yaml,
        workspace_date_min="2025-05-01",
        workspace_date_max="2025-05-10",
    )
    assert resp2.status == ResponseStatus.ANSWERED
    assert resp2.answer is not None and resp2.answer.value == 70000
    assert trace2.llm_calls == 2
