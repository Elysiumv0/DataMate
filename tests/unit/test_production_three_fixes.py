"""Production regression tests for the 3 concrete flaws discovered during live stress testing:
1. Code-level currency hallucination guard (no invented VND/USD on currency-less datasets like Northwind).
2. Single-connection RLS batching (`include_entity_index=False`) preserving strict DETACH & RLS isolation.
3. Baseline-excluding-outlier contract in prompts, monitor investigations & Watchdog scanner.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

from datamate.agent.context.prompts import SYSTEM_PROMPT
from datamate.agent.guardrails.verifier import detect_allowed_currencies, verify_candidate_response
from datamate.agent.tools.sandbox import create_ephemeral_rls_connection, execute_duckdb_readonly
from datamate.agent.watchdog.scanner import scan_workspace_anomalies
from datamate.core.contracts.response import (
    AgentResponse,
    AnalyticalFinding,
    AnalyticalReport,
    EvidenceItem,
    EvidencePayload,
    MetricClaim,
    ResponseStatus,
    TypedAnswer,
)


def test_fix1_code_level_currency_guard_strips_invented_vnd_on_generic_dataset() -> None:
    # Northwind-like context card & Vietnamese question with NO currency specified anywhere
    allowed = detect_allowed_currencies(
        context_card="TABLE orders(order_id, order_date, ship_country)\nTABLE order_details(unit_price, quantity, discount)",
        question="Tại sao doanh thu năm 2016 giảm so với 2015?",
        business_rules="",
    )
    assert allowed == set()

    # Even if an LLM ignores the system prompt and hallucinates VND, the Verifier deterministically strips it!
    cand = AgentResponse(
        trace_id="t1",
        workspace_id="northwind_erp",
        snapshot_id="snap_1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(
            value_type="number",
            value=-854784.36,
            unit="VND",
            formatted="Doanh thu năm 2016 giảm 854,784.36 VND so với năm 2015.",
        ),
        analysis=AnalyticalReport(
            executive_summary="Tổng doanh thu giảm từ 41.42 triệu VND xuống 40.57 triệu VND.",
            findings=[
                AnalyticalFinding(
                    title="Nhóm Dairy Products giảm mạnh",
                    detail="Giảm 243,355 VND trong năm 2016.",
                    metrics=[MetricClaim(label="Chênh lệch", value=-854784.36, unit="VND")],
                    evidence_ids=["ev_1"],
                )
            ],
        ),
        evidence=EvidencePayload(engine="duckdb_sql", code="SELECT -854784.36 FROM orders", tables_used=["orders"]),
        evidence_trail=[
            EvidenceItem(
                evidence_id="ev_1",
                engine="duckdb_sql",
                code="SELECT -854784.36 FROM orders",
                tables_used=["orders"],
                observed_numbers=[-854784.36, 41423456.72, 40568672.36, -243355.0],
            )
        ],
    )
    res = verify_candidate_response(cand, allowed_currencies=allowed)
    assert res.passed
    assert res.response.answer is not None
    assert res.response.answer.unit is None
    assert "VND" not in (res.response.answer.formatted or "")
    assert "854,784.36" in (res.response.answer.formatted or "")
    assert res.response.analysis is not None
    assert "VND" not in res.response.analysis.executive_summary
    assert "VND" not in res.response.analysis.findings[0].detail
    assert res.response.analysis.findings[0].metrics[0].unit is None

    # Conversely, if workspace rules or schema explicitly specify VND, VND MUST be preserved!
    allowed_vn = detect_allowed_currencies(
        context_card="TABLE ban_hang(doanh_thu_vnd, gia_von)",
        question="Tổng doanh thu?",
        business_rules="Đơn vị tiền tệ mặc định là VND.",
    )
    assert "VND" in allowed_vn
    res_vn = verify_candidate_response(cand, allowed_currencies=allowed_vn)
    assert res_vn.passed
    assert res_vn.response.answer is not None
    assert res_vn.response.answer.unit == "VND"
    assert "VND" in (res_vn.response.answer.formatted or "")


def test_fix2_single_connection_rls_batch_without_entity_index_preserves_isolation(tmp_path: Path) -> None:
    db = tmp_path / "role.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE sales(country VARCHAR, rev DOUBLE)")
    con.execute("INSERT INTO sales VALUES ('United Kingdom', 100), ('United Kingdom', 200), ('Germany', 999)")
    con.execute("CREATE TABLE _dm_entity_index(table_name VARCHAR, column_name VARCHAR, raw_value VARCHAR)")
    con.execute("INSERT INTO _dm_entity_index VALUES ('sales', 'country', 'United Kingdom'), ('sales', 'country', 'Germany')")
    con.close()

    # Open ONE isolated RLS connection skipping _dm_entity_index for Dashboard pin batch
    rls_con = create_ephemeral_rls_connection(
        db,
        row_filters={"country": ["United Kingdom"]},
        include_entity_index=False,
    )
    try:
        # Security invariant: source DB MUST be detached (only 'memory' attached)
        attached = [str(r[1]) for r in rls_con.execute("PRAGMA database_list;").fetchall()]
        assert attached == ["memory"]
        # _dm_entity_index stays empty (skipped for performance)
        assert rls_con.execute("SELECT COUNT(*) FROM _dm_entity_index").fetchone()[0] == 0

        # Execute 2 separate pins on the SAME connection (zero redundant RLS copy!)
        r1 = execute_duckdb_readonly(db, "SELECT country, SUM(rev) FROM sales GROUP BY 1", connection=rls_con)
        r2 = execute_duckdb_readonly(db, "SELECT COUNT(*) FROM sales", connection=rls_con)
        assert r1.ok and r1.rows == [["United Kingdom", 300.0]]
        assert r2.ok and r2.rows == [[2]]
    finally:
        rls_con.close()


def test_fix3_baseline_excluding_outlier_contract_in_prompt_and_scanner(tmp_path: Path) -> None:
    from datamate.core.config import DataMateConfig
    from datamate.infra.storage.catalog_store import SQLiteCatalogStore
    from datamate.infra.storage.object_store import LocalObjectStore
    from datamate.ingestion.pipeline import IngestPipeline

    # System prompt explicitly enforces baseline-excluding-outlier & unit price vs unit cost decomposition
    assert "baseline contamination" in SYSTEM_PROMPT.lower()
    assert "đơn giá bán" in SYSTEM_PROMPT.lower() and "đơn giá vốn" in SYSTEM_PROMPT.lower()

    # Build a real Gold DuckDB snapshot via IngestPipeline and verify Watchdog scanner's investigation prompt
    cfg = DataMateConfig(data_root=tmp_path / ".dm")
    obj = LocalObjectStore(cfg.object_store_root)
    cat = SQLiteCatalogStore(cfg.catalog_db_path)
    pipe = IngestPipeline(config=cfg, object_store=obj, catalog_store=cat)
    csv_p = tmp_path / "ban_hang.csv"
    csv_p.write_text(
        "\n".join(
            [
                "ma_don,ngay,chi_nhanh,doanh_thu",
                "D1,2026-01-10,CN_HN,100",
                "D2,2026-02-10,CN_HN,105",
                "D3,2026-03-10,CN_HN,98",
                "D4,2026-04-10,CN_HN,102",
                "D5,2026-05-10,CN_HN,99",
                "D6,2026-06-10,CN_HN,950",
            ]
        ),
        encoding="utf-8",
    )
    manifest, _ = pipe.ingest_files(workspace_id="ws_spike", input_files=[("ban_hang.csv", csv_p)])
    gold_db = obj.resolve_path(manifest.gold_duckdb_key)
    signals, _ = scan_workspace_anomalies(db_path=gold_db, max_signals=6)
    assert signals
    spike_qs = [s.investigation_question for s in signals if "2026-06" in s.investigation_question]
    assert spike_qs
    assert any("baseline" in q.lower() or "loại" in q.lower() for q in spike_qs)
