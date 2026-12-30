"""Unit tests for Gold Semantic Layer: PK/FK/Grain inference, dedup views, fan-out risk, and guardrails."""

from __future__ import annotations

from pathlib import Path

import duckdb

from datamate.core.config import DataMateConfig
from datamate.ingestion.pipeline import IngestPipeline
from datamate.infra.observability.metrics import MetricsRegistry


def test_gold_semantic_layer_pk_fk_dedup_and_guardrails(tmp_path: Path):
    upload = tmp_path / "biz_multi"
    upload.mkdir()

    # 1. Order header (unique ma_hoa_don)
    (upload / "HoaDon.csv").write_text(
        "MaHoaDon,NgayLap,TrangThai,TongTienHang\n"
        "HD001,01/05/2025,Hoàn thành,100000\n"
        "HD002,02/05/2025,Hoàn thành,150000\n"
        "HD003,03/05/2025,Hoàn thành,80000\n",
        encoding="utf-8-sig",
    )
    # 2. Order lines (many lines per order + 1 exact export-error duplicate row inside HD001)
    (upload / "ChiTietHoaDon.csv").write_text(
        "MaHoaDon,STT,MaHang,SoLuong,ThanhTien\n"
        "HD001,1,SP01,2,60000\n"
        "HD001,1,SP01,2,60000\n"
        "HD001,2,SP02,1,40000\n"
        "HD002,1,SP01,3,90000\n"
        "HD002,2,SP03,2,60000\n"
        "HD003,1,SP02,2,80000\n",
        encoding="utf-8-sig",
    )
    # 3. Product catalog (unique ma_hang)
    (upload / "SanPham.csv").write_text(
        "MaHang,TenHang,DonVi\n"
        "SP01,Cà phê sữa,ly\n"
        "SP02,Trà đào,ly\n"
        "SP03,Bạc xỉu,ly\n",
        encoding="utf-8-sig",
    )

    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipeline = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, dq = pipeline.ingest_directory(workspace_id="ws_sem", directory=upload)

    assert dq.all_rows_conserved is True
    assert manifest.semantic_model_key is not None
    assert manifest.relationship_count >= 2
    assert manifest.negative_guardrail_count >= 4

    # Verify YAML artifact exists and contains expected sections
    yaml_text = pipeline.object_store.get_bytes(manifest.semantic_model_key).decode("utf-8")
    assert 'table_name: "hoa_don"' in yaml_text
    assert 'table_role: "order_header"' in yaml_text
    assert 'cardinality: "many_to_one"' in yaml_text
    assert 'code: "MISSING_COGS"' in yaml_text

    # Verify Gold DuckDB semantic tables + dedup view
    gold_path = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)
    con = duckdb.connect(str(gold_path), read_only=True)
    try:
        # Check table specs
        t_rows = {
            r[0]: r
            for r in con.execute(
                "SELECT table_name, table_role, primary_key_candidates, exact_duplicate_rows, duplicate_policy "
                "FROM _dm_semantic_tables"
            ).fetchall()
        }
        assert t_rows["hoa_don"][1] == "order_header"
        assert "ma_hoa_don" in t_rows["hoa_don"][2]
        assert t_rows["chi_tiet_hoa_don"][1] == "order_line"
        assert t_rows["chi_tiet_hoa_don"][3] == 1  # 1 exact duplicate row detected!
        assert t_rows["chi_tiet_hoa_don"][4] == "dedup_within_order"

        # Dedup view removes the 1 export-error duplicate while base table keeps all 6 rows
        assert con.execute("SELECT COUNT(*) FROM chi_tiet_hoa_don").fetchone()[0] == 6
        assert con.execute("SELECT COUNT(*) FROM _dm_dedup_chi_tiet_hoa_don").fetchone()[0] == 5

        # Check empirically verified FK relationships
        rels = con.execute(
            "SELECT from_table, from_column, to_table, to_column, cardinality, overlap_ratio, fanout_risk "
            "FROM _dm_semantic_relationships"
        ).fetchall()
        rel_set = {(r[0], r[1], r[2], r[3], r[4], r[6]) for r in rels}
        assert ("chi_tiet_hoa_don", "ma_hoa_don", "hoa_don", "ma_hoa_don", "many_to_one", False) in rel_set
        assert ("chi_tiet_hoa_don", "ma_hang", "san_pham", "ma_hang", "many_to_one", False) in rel_set

        # Check negative guardrails
        codes = {r[0] for r in con.execute("SELECT code FROM _dm_negative_guardrails").fetchall()}
        assert "MISSING_COGS" in codes
        assert "MISSING_BATCH_EXPIRY" in codes
        assert "MISSING_CUSTOMER_ADDRESS" in codes
    finally:
        con.close()


def test_sales_ma_phieu_is_order_key_and_gets_dedup_view(tmp_path: Path):
    upload = tmp_path / "biz_sales_receipt"
    upload.mkdir()
    (upload / "SoBanHang.csv").write_text(
        "MaPhieu,NgayLap,TenSP,Tien,GhiChuTT\n"
        "P001,01/05/2025,Cà phê,100,Hoàn thành\n"
        "P001,01/05/2025,Cà phê,100,Hoàn thành\n"
        "P001,01/05/2025,Trà đào,200,Hoàn thành\n"
        "P002,02/05/2025,Cà phê,50,Hoàn thành\n",
        encoding="utf-8-sig",
    )
    pipeline = IngestPipeline(
        config=DataMateConfig(data_root=tmp_path / "store"),
        metrics=MetricsRegistry(),
    )
    manifest, _ = pipeline.ingest_directory(workspace_id="ws_receipt", directory=upload)
    gold_path = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)

    con = duckdb.connect(str(gold_path), read_only=True)
    try:
        spec = con.execute(
            "SELECT table_role, exact_duplicate_rows, duplicate_policy "
            "FROM _dm_semantic_tables WHERE table_name='so_ban_hang'"
        ).fetchone()
        assert spec == ("order_line", 1, "dedup_within_order")
        assert con.execute("SELECT SUM(tien) FROM so_ban_hang").fetchone()[0] == 450
        assert con.execute("SELECT SUM(tien) FROM _dm_dedup_so_ban_hang").fetchone()[0] == 350
    finally:
        con.close()


def test_gold_semantic_flags_fanout_risk_on_many_to_many(tmp_path: Path):
    upload = tmp_path / "biz_fanout"
    upload.mkdir()

    # Both tables have repeated ma_hoa_don -> joining directly causes row fan-out!
    (upload / "ChiTietHoaDon.csv").write_text(
        "MaHoaDon,MaHang,ThanhTien\n"
        "HD1,SP1,10000\nHD1,SP2,20000\nHD2,SP1,15000\nHD2,SP3,25000\nHD3,SP1,30000\n",
        encoding="utf-8-sig",
    )
    (upload / "ThanhToan.csv").write_text(
        "MaHoaDon,SoTienThu\n"
        "HD1,15000\nHD1,15000\nHD2,20000\nHD2,20000\nHD3,30000\n",
        encoding="utf-8-sig",
    )

    cfg = DataMateConfig(data_root=tmp_path / "store")
    pipeline = IngestPipeline(config=cfg, metrics=MetricsRegistry())
    manifest, _ = pipeline.ingest_directory(workspace_id="ws_fanout", directory=upload)

    gold_path = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)
    con = duckdb.connect(str(gold_path), read_only=True)
    try:
        rels = con.execute(
            "SELECT cardinality, fanout_risk, join_warning FROM _dm_semantic_relationships"
        ).fetchall()
        assert len(rels) == 1
        assert rels[0][0] == "many_to_many"
        assert rels[0][1] is True
        assert "fan-out" in rels[0][2]
    finally:
        con.close()
