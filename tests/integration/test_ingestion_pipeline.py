"""End-to-end tests for Medallion DE pipeline on synthetic messy Vietnamese spreadsheets."""

from __future__ import annotations

from pathlib import Path

import duckdb
import openpyxl

from datamate.core.config import DataMateConfig
from datamate.ingestion.pipeline import IngestPipeline
from datamate.infra.observability.metrics import MetricsRegistry


def _create_messy_monthly_xlsx(path: Path) -> None:
    wb = openpyxl.Workbook()
    ws1 = wb.active
    ws1.title = "Thang 02 2025"
    # 2-tier group banner header + real header + messy prices + dd/mm no-year + subtotal + "Total" product
    ws1.append(["Đơn", "", "Hàng", "", "Tiền"])
    ws1.append(["Mã hóa đơn", "Ngày bán", "Tên hàng", "Số lượng", "Trị giá", "Email"])
    ws1.append(["ORD001", "01/02", "Cà phê sữa (M)", "2 ly", "70.000đ", None])
    ws1.append([None, None, "Bay thợ hồ Total 160mm", 1, "38k", None])  # continuation row -> forward-fill!
    ws1.append(["ORD002", "02/02", "Trà đào (L)", "3 ly", "bad_price_xyz", None])  # quarantine row!
    ws1.append(["Tổng cộng", "", "", "", "108.000đ", ""])  # subtotal -> dropped!

    ws2 = wb.create_sheet("Thang 03 2025")
    ws2.append(["Mã hóa đơn", "Ngày bán", "Tên hàng", "Số lượng", "Trị giá", "Email"])
    for idx in range(3, 11):
        ws2.append([f"ORD{idx:03d}", f"{idx:02d}/03", "Cà phê đen (M)", 2, "50.000đ", None])
    wb.save(path)


def test_medallion_pipeline_messy_xlsx_quarantine_ffill_and_gold(tmp_path: Path):
    upload_dir = tmp_path / "uploads"
    upload_dir.mkdir()
    xlsx_path = upload_dir / "SoBanHang_1.xlsx"
    _create_messy_monthly_xlsx(xlsx_path)

    cfg = DataMateConfig(data_root=tmp_path / "store")
    metrics = MetricsRegistry()
    pipeline = IngestPipeline(config=cfg, metrics=metrics)

    manifest, dq = pipeline.ingest_directory(workspace_id="ws_cafe_01", directory=upload_dir)

    assert dq.all_rows_conserved is True
    assert dq.total_tables == 1
    assert dq.total_silver_rows == 10  # ORD001 (2 lines) + ORD003..ORD010 (8 lines)
    assert dq.total_quarantined_rows == 1  # ORD002 bad_price_xyz
    assert manifest.reused_from_idempotency is False

    tbl = manifest.silver_tables[0]
    assert tbl.table_name == "so_ban_hang"
    assert tbl.coalesced_from_parts is True
    assert tbl.row_conservation.subtotal_rows_dropped == 1
    assert tbl.date_coverage_min == "2025-02-01"
    assert tbl.date_coverage_max == "2025-03-10"

    # Verify Gold DuckDB read-only query, forward-fill, extracted unit, quarantine & entity search
    gold_path = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)
    con = duckdb.connect(str(gold_path), read_only=True)
    try:
        rows = con.execute(
            "SELECT ma_hoa_don, ngay_ban, ten_hang, so_luong, so_luong__unit, tri_gia, email "
            "FROM so_ban_hang ORDER BY ma_hoa_don, ten_hang"
        ).fetchall()
        assert len(rows) == 10
        # Continuation row forward-filled ma_hoa_don & ngay_ban, kept Bay thợ hồ Total 160mm, left Email NULL!
        bay_row = [r for r in rows if "Total 160mm" in r[2]][0]
        assert bay_row[0] == "ORD001"
        assert str(bay_row[1]) == "2025-02-01"
        assert bay_row[5] == 38000
        assert bay_row[6] is None

        # Extracted unit column preserved 'ly'
        cf_row = [r for r in rows if "Cà phê sữa" in r[2]][0]
        assert cf_row[3] == 2
        assert cf_row[4] == "ly"
        assert cf_row[5] == 70000

        # Quarantine table exists and records reason
        q_rows = con.execute("SELECT ma_hoa_don, _dm_quarantine_reason FROM _dm_quarantine_so_ban_hang").fetchall()
        assert len(q_rows) == 1
        assert q_rows[0][0] == "ORD002"
        assert "tri_gia" in q_rows[0][1]

        # Entity search index resolves accentless query 'ca phe sua' -> 'Cà phê sữa (M)'
        hits = con.execute(
            "SELECT raw_value FROM _dm_entity_index WHERE folded_value LIKE '%ca phe sua%'"
        ).fetchall()
        assert any(h[0] == "Cà phê sữa (M)" for h in hits)
    finally:
        con.close()

    # Re-ingest identical directory -> idempotency hit!
    manifest2, _ = pipeline.ingest_directory(workspace_id="ws_cafe_01", directory=upload_dir)
    assert manifest2.reused_from_idempotency is True
    assert manifest2.snapshot_id == manifest.snapshot_id


def test_schema_drift_detection_between_snapshots(tmp_path: Path):
    d1 = tmp_path / "v1"
    d2 = tmp_path / "v2"
    d1.mkdir()
    d2.mkdir()
    (d1 / "orders.csv").write_text("ma_don,ngay,tien\nD1,01/05/2025,50000\n", encoding="utf-8-sig")
    (d2 / "orders.csv").write_text("ma_don,ngay,kenh\nD1,01/05/2025,Shopee\n", encoding="utf-8-sig")

    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipeline = IngestPipeline(config=cfg, metrics=MetricsRegistry())

    _, dq1 = pipeline.ingest_directory(workspace_id="ws_drift", directory=d1)
    assert dq1.schema_drift == []

    _, dq2 = pipeline.ingest_directory(workspace_id="ws_drift", directory=d2)
    drift_types = {e.drift_type for e in dq2.schema_drift}
    assert "column_removed" in drift_types
    assert "column_added" in drift_types
    assert dq2.overall_status == "warn"
