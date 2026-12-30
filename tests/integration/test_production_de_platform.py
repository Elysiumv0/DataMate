"""Comprehensive verification suite for Pha 4.1 — Production Data Engineering Platform.

Tests all 9 locked architectural invariants plus operational readiness:
  1. No silent data loss on `full_replace`: Impact Preview + `DataReductionConfirmationRequired`.
  2. Strict upsert: `row_upsert` with `updated_at` stale-file protection, `order_group_replace`
     when `order_id` lacks `line_id`, and `UnsupportedUpsertError` (NO content-hash fallback!).
  3. Upsert & Silver->Gold Reconciliation Gate (`incoming_accounted_ok`, `table_balance_ok`,
     exact numeric SUM checksums, physical RBAC leak check) blocking bad publish while keeping
     the previous `active_snapshot_id` live.
  4. Zero-Trust Default-Deny TBAC (`unreviewed` & newly drifted columns hidden from non-owner).
  5. Tag Propagation (Taint Inheritance) into `_dm_dedup_*`, `_dm_entity_index`, `_dm_table_catalog`,
     and Approved Marts (`mart_profit` using `gia_von` hidden from `operator`, visible to `analyst`/`owner`).
  6. Physical per-role DuckDB isolation + `enable_external_access=false` + `lock_configuration=true`.
  7. Ephemeral RLS (`create_ephemeral_rls_connection`): filters rows + `_dm_entity_index` + omits
     unscoped marts + enforces `DETACH` (`PRAGMA database_list == ['memory']`).
  8. Policy-Aware Rollback: revoking a column in policy_v2 and rolling back to snap_1 rebuilds
     role DBs under policy_v2 so revoked column NEVER leaks back.
  9. Cache key isolation by `(role_id, rbac_policy_version, snapshot_id)`.
 10. Ops: Backup -> GDPR Purge -> Restore (with SHA-256 tamper detection), Bronze Backfill,
     Data Freshness SLA, Quarantine Inspector, `SecretStr` hygiene, and `S3ObjectStore` contract.
"""

from __future__ import annotations

import io
import tarfile
from pathlib import Path
from typing import Any

import duckdb
import pytest

from datamate.agent.tools.sandbox import create_ephemeral_rls_connection, execute_duckdb_readonly
from datamate.core.config import DataMateConfig
from datamate.core.contracts.response import AgentResponse, ResponseStatus, TypedAnswer
from datamate.infra.memory.cache import DeterministicQueryCache
from datamate.infra.memory.store import AgentMemoryStore, WorkspaceProfile
from datamate.infra.storage.backup import (
    export_workspace_backup,
    purge_workspace_data,
    restore_workspace_backup,
)
from datamate.infra.storage.s3_object_store import S3ObjectStore
from datamate.ingestion.merge import (
    DataReductionConfirmationRequired,
    UnsupportedUpsertError,
)
from datamate.ingestion.ops import (
    backfill_workspace_from_bronze,
    check_data_freshness_sla,
    inspect_quarantine_rows,
)
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import (
    ApprovedMartSpec,
    ColumnClassification,
    RolePolicy,
    WorkspaceRBACPolicy,
    suggest_unreviewed_classifications,
)
from datamate.ingestion.reconcile import ReconciliationError, reconcile_silver_and_gold


def _write_csv(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.strip() + "\n", encoding="utf-8")
    return path


def _make_pipeline(tmp_path: Path) -> IngestPipeline:
    cfg = DataMateConfig(data_root=tmp_path / ".datamate")
    return IngestPipeline(cfg)


# ---------------------------------------------------------------------------
# Invariant 1: Impact Preview & Data Reduction Guard
# ---------------------------------------------------------------------------
def test_full_replace_blocks_data_reduction_without_confirmation(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    f_v1 = _write_csv(
        tmp_path / "v1" / "don_hang.csv",
        """
ma_don,ngay,san_pham,so_luong,thanh_tien
DH01,2026-01-10,Ca phe sua,2,70000
DH02,2026-02-15,Tra dao,1,45000
DH03,2026-03-20,Bac xiu,3,120000
        """,
    )
    snap1, _ = pipe.ingest_files(workspace_id="ws_guard", input_files=[("don_hang.csv", f_v1)])
    assert pipe.catalog_store.get_active_snapshot("ws_guard")["snapshot_id"] == snap1.snapshot_id

    # Shop accidentally uploads only March file under full_replace -> drops Jan/Feb rows!
    f_v2 = _write_csv(
        tmp_path / "v2" / "don_hang.csv",
        """
ma_don,ngay,san_pham,so_luong,thanh_tien
DH03,2026-03-20,Bac xiu,3,120000
        """,
    )
    with pytest.raises(DataReductionConfirmationRequired) as exc_info:
        pipe.ingest_files(
            workspace_id="ws_guard",
            input_files=[("don_hang.csv", f_v2)],
            ingest_mode="full_replace",
            confirm_data_reduction=False,
        )
    assert "trước=3 dòng, dự kiến=1 dòng" in str(exc_info.value)
    assert "confirm_data_reduction=True" in str(exc_info.value)
    # Active pointer MUST remain unchanged on snap1!
    assert pipe.catalog_store.get_active_snapshot("ws_guard")["snapshot_id"] == snap1.snapshot_id

    # Explicit confirmation succeeds and flips pointer to snap2
    snap2, _ = pipe.ingest_files(
        workspace_id="ws_guard",
        input_files=[("don_hang.csv", f_v2)],
        ingest_mode="full_replace",
        confirm_data_reduction=True,
    )
    assert snap2.snapshot_id != snap1.snapshot_id
    assert pipe.catalog_store.get_active_snapshot("ws_guard")["snapshot_id"] == snap2.snapshot_id


# ---------------------------------------------------------------------------
# Invariants 2 & 3: Strict Row Upsert (updated_at priority), Order-Group Replace, NO Content-Hash Fallback
# ---------------------------------------------------------------------------
def test_row_upsert_status_change_and_stale_file_protection(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    # Initial load: DH01 delivered at 2026-03-05, DH02 delivered at 2026-03-06
    f1 = _write_csv(
        tmp_path / "b1" / "orders.csv",
        """
order_id,ngay,trang_thai,thanh_tien,updated_at
DH01,2026-03-01,da_giao,100000,2026-03-05
DH02,2026-03-02,da_giao,200000,2026-03-06
        """,
    )
    snap1, _ = pipe.ingest_files(workspace_id="ws_upsert", input_files=[("orders.csv", f1)])
    assert snap1.reconciliation_passed is True

    # Batch 2 (newer): DH01 changed to tra_hang (2026-03-10), DH03 inserted
    f2 = _write_csv(
        tmp_path / "b2" / "orders.csv",
        """
order_id,ngay,trang_thai,thanh_tien,updated_at
DH01,2026-03-01,tra_hang,100000,2026-03-10
DH03,2026-03-08,da_giao,300000,2026-03-08
        """,
    )
    snap2, _ = pipe.ingest_files(
        workspace_id="ws_upsert",
        input_files=[("orders.csv", f2)],
        ingest_mode="row_upsert",
        primary_keys={"orders": ["order_id"]},
    )
    gold2 = pipe.object_store.resolve_path(snap2.gold_duckdb_key)
    res = execute_duckdb_readonly(gold2, "SELECT order_id, trang_thai, thanh_tien FROM orders ORDER BY order_id")
    assert res.ok
    # Exactly 3 rows (NO double-counting of DH01!), and DH01 is now tra_hang
    assert res.rows == [
        ["DH01", "tra_hang", 100000],
        ["DH02", "da_giao", 200000],
        ["DH03", "da_giao", 300000],
    ]

    # Batch 3 (STALE accidental re-upload from 2026-03-02 saying DH01 is da_giao!)
    f_stale = _write_csv(
        tmp_path / "b3" / "orders.csv",
        """
order_id,ngay,trang_thai,thanh_tien,updated_at
DH01,2026-03-01,da_giao,100000,2026-03-02
        """,
    )
    snap3, _ = pipe.ingest_files(
        workspace_id="ws_upsert",
        input_files=[("orders.csv", f_stale)],
        ingest_mode="row_upsert",
        primary_keys={"orders": ["order_id"]},
    )
    gold3 = pipe.object_store.resolve_path(snap3.gold_duckdb_key)
    res3 = execute_duckdb_readonly(gold3, "SELECT order_id, trang_thai FROM orders WHERE order_id = 'DH01'")
    assert res3.ok
    # Stale upload MUST NOT overwrite newer status 'tra_hang'!
    assert res3.rows == [["DH01", "tra_hang"]]


def test_order_group_replace_and_reject_missing_key(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    # Multi-line order table WITHOUT line_id
    f1 = _write_csv(
        tmp_path / "g1" / "chi_tiet.csv",
        """
order_id,ngay,san_pham,thanh_tien
DH01,2026-04-01,Bia Tiger,200000
DH01,2026-04-01,Nuoc suoi,20000
DH02,2026-04-02,Ca phe,50000
        """,
    )
    snap1, _ = pipe.ingest_files(workspace_id="ws_grp", input_files=[("chi_tiet.csv", f1)])

    # Re-export of DH01 now has only 1 line (Nuoc suoi removed) + new order DH03
    f2 = _write_csv(
        tmp_path / "g2" / "chi_tiet.csv",
        """
order_id,ngay,san_pham,thanh_tien
DH01,2026-04-01,Bia Tiger,200000
DH03,2026-04-03,Tra sua,45000
        """,
    )
    snap2, _ = pipe.ingest_files(
        workspace_id="ws_grp",
        input_files=[("chi_tiet.csv", f2)],
        ingest_mode="order_group_replace",
        order_keys={"chi_tiet": "order_id"},
    )
    gold2 = pipe.object_store.resolve_path(snap2.gold_duckdb_key)
    res = execute_duckdb_readonly(gold2, "SELECT order_id, san_pham, thanh_tien FROM chi_tiet ORDER BY order_id, san_pham")
    assert res.ok
    assert res.rows == [
        ["DH01", "Bia Tiger", 200000],
        ["DH02", "Ca phe", 50000],
        ["DH03", "Tra sua", 45000],
    ]

    # Attempting row_upsert on a table with NO unique PK and NO order_key MUST FAIL (NO content-hash fallback!)
    f_nokey = _write_csv(
        tmp_path / "nk" / "chi_tiet.csv",
        """
order_id,ngay,san_pham,thanh_tien
DH09,2026-04-05,Banh mi,25000
        """,
    )
    with pytest.raises(UnsupportedUpsertError):
        pipe.ingest_files(
            workspace_id="ws_grp",
            input_files=[("chi_tiet.csv", f_nokey)],
            ingest_mode="row_upsert",
            # Deliberately omit primary_keys on a multi-line table with duplicate order_ids
        )
    # Active pointer must still point to snap2!
    assert pipe.catalog_store.get_active_snapshot("ws_grp")["snapshot_id"] == snap2.snapshot_id


# ---------------------------------------------------------------------------
# Invariants 4, 5, 6, 7, 8: Zero-Trust TBAC, Taint Propagation, Physical Role DBs, DETACH RLS, Policy-Aware Rollback
# ---------------------------------------------------------------------------
def test_zero_trust_tbac_taint_propagation_detach_rls_and_policy_aware_rollback(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    f1 = _write_csv(
        tmp_path / "rbac_v1" / "ban_hang.csv",
        """
ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von,sdt_khach,cot_moi_chua_duyet
DH01,2026-05-01,CN_HN,Ca phe,2,100000,40000,0901111111,secret_alpha
DH02,2026-05-02,CN_HCM,Tra dao,3,150000,60000,0902222222,secret_beta
        """,
    )

    # Policy v1:
    # - `san_pham`, `chi_nhanh`, `ngay`, `ma_don`, `so_luong`, `doanh_thu`: approved `public_ops`
    # - `gia_von`: approved `financial_margin`
    # - `sdt_khach`: approved `pii_customer`
    # - `cot_moi_chua_duyet`: UNREVIEWED (default-deny for everyone except owner!)
    # - Approved Mart `mart_profit`: depends on (`ban_hang`, `doanh_thu`) + (`ban_hang`, `gia_von`)
    #   -> inherits `financial_margin` taint -> allowed for `owner` & `analyst`, HIDDEN from `operator`!
    policy_v1 = WorkspaceRBACPolicy(
        workspace_id="ws_rbac",
        policy_version="rbac-v1",
        classifications=[
            ColumnClassification(table_name="ban_hang", column_name="ma_don", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="ngay", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="chi_nhanh", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="san_pham", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="so_luong", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="doanh_thu", tags=["public_ops"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="gia_von", tags=["financial_margin"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="sdt_khach", tags=["pii_customer"], review_status="approved"),
            ColumnClassification(table_name="ban_hang", column_name="cot_moi_chua_duyet", tags=["public_ops"], review_status="unreviewed"),
        ],
        roles=[
            RolePolicy(role_id="owner", is_owner=True),
            RolePolicy(role_id="analyst", allowed_tags=["public_ops", "financial_margin"]),
            RolePolicy(role_id="operator", allowed_tags=["public_ops"]),
        ],
        approved_marts=[
            ApprovedMartSpec(
                mart_name="mart_profit",
                sql="SELECT chi_nhanh, SUM(doanh_thu - gia_von) AS loi_nhuan FROM ban_hang GROUP BY chi_nhanh",
                source_columns=[
                    ("ban_hang", "chi_nhanh"),
                    ("ban_hang", "doanh_thu"),
                    ("ban_hang", "gia_von"),
                ],
            ),
            ApprovedMartSpec(
                mart_name="mart_org_total",
                sql="SELECT SUM(doanh_thu) AS tong_dt FROM ban_hang",
                source_columns=[("ban_hang", "doanh_thu")],
            ),
        ],
    )

    snap1, _ = pipe.ingest_files(
        workspace_id="ws_rbac",
        input_files=[("ban_hang.csv", f1)],
        rbac_policy=policy_v1,
    )
    assert snap1.reconciliation_passed is True
    assert set(snap1.role_duckdb_keys.keys()) == {"owner", "analyst", "operator"}

    owner_db = pipe.object_store.resolve_path(snap1.role_duckdb_keys["owner"])
    analyst_db = pipe.object_store.resolve_path(snap1.role_duckdb_keys["analyst"])
    operator_db = pipe.object_store.resolve_path(snap1.role_duckdb_keys["operator"])

    # Verify Owner sees everything including unreviewed column and mart_profit
    r_own = execute_duckdb_readonly(owner_db, "SELECT cot_moi_chua_duyet, gia_von, sdt_khach FROM ban_hang ORDER BY ma_don")
    assert r_own.ok and len(r_own.rows) == 2

    # Verify Operator CANNOT see gia_von, sdt_khach, cot_moi_chua_duyet, OR mart_profit!
    r_op_cols = execute_duckdb_readonly(
        operator_db,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'ban_hang' ORDER BY column_name",
    )
    assert r_op_cols.ok
    op_cols = {r[0] for r in r_op_cols.rows}
    assert "doanh_thu" in op_cols
    assert "gia_von" not in op_cols
    assert "sdt_khach" not in op_cols
    assert "cot_moi_chua_duyet" not in op_cols  # Default-deny on unreviewed column!

    # Taint propagation check: mart_profit MUST NOT exist in operator.duckdb, MUST exist in analyst.duckdb!
    r_op_mart = execute_duckdb_readonly(operator_db, "SELECT * FROM mart_profit")
    assert not r_op_mart.ok
    r_an_mart = execute_duckdb_readonly(analyst_db, "SELECT chi_nhanh, loi_nhuan FROM mart_profit ORDER BY chi_nhanh")
    assert r_an_mart.ok and r_an_mart.rows == [["CN_HCM", 90000], ["CN_HN", 60000]]

    # Taint propagation check in _dm_entity_index: operator MUST NOT see phone numbers or unreviewed secrets!
    r_op_idx = execute_duckdb_readonly(
        operator_db,
        "SELECT column_name, raw_value FROM _dm_entity_index WHERE column_name IN ('sdt_khach', 'cot_moi_chua_duyet')",
    )
    assert r_op_idx.ok and r_op_idx.rows == []

    # Physical Sandbox Isolation check: operator CANNOT bypass via read_parquet or SET enable_external_access=true!
    silver_pq = pipe.object_store.resolve_path(snap1.silver_tables[0].parquet_object_key)
    r_escape_pq = execute_duckdb_readonly(operator_db, f"SELECT * FROM read_parquet('{silver_pq.as_posix()}')")
    assert not r_escape_pq.ok
    r_unlock = execute_duckdb_readonly(operator_db, "SET enable_external_access=true; SELECT 1;")
    assert not r_unlock.ok

    # Invariant 7: Ephemeral RLS with mandatory DETACH + entity index filtering + unscoped mart omission
    rls_con = create_ephemeral_rls_connection(operator_db, row_filters={"chi_nhanh": ["CN_HN"]})
    try:
        # Must have ONLY `memory` attached — source DB is truly DETACHed!
        attached = [str(r[1]) for r in rls_con.execute("PRAGMA database_list;").fetchall()]
        assert attached == ["memory"]
        # Only CN_HN rows visible
        rows = rls_con.execute("SELECT ma_don, chi_nhanh, san_pham FROM ban_hang").fetchall()
        assert rows == [("DH01", "CN_HN", "Ca phe")]
        # _dm_entity_index MUST NOT leak 'Tra dao' or 'CN_HCM' from the other branch!
        idx_vals = {
            str(r[0])
            for r in rls_con.execute("SELECT raw_value FROM _dm_entity_index").fetchall()
        }
        assert "CN_HCM" not in idx_vals
        assert "Tra dao" not in idx_vals
        # Unscoped org-wide mart `mart_org_total` (no chi_nhanh col) MUST be omitted under RLS!
        with pytest.raises(Exception):
            rls_con.execute("SELECT * FROM mart_org_total")
        # External access is locked inside RLS connection too
        with pytest.raises(Exception):
            rls_con.execute(f"SELECT * FROM read_parquet('{silver_pq.as_posix()}')")
    finally:
        rls_con.close()

    # Invariant 8: Policy-Aware Rollback!
    # Publish snap2 with policy_v2 where `doanh_thu` is REVOKED from `operator` (retagged to `financial_margin`),
    # plus a newly drifted column `ghi_chu_moi`.
    f2 = _write_csv(
        tmp_path / "rbac_v2" / "ban_hang.csv",
        """
ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von,sdt_khach,cot_moi_chua_duyet,ghi_chu_moi
DH01,2026-05-01,CN_HN,Ca phe,2,100000,40000,0901111111,secret_alpha,note1
DH02,2026-05-02,CN_HCM,Tra dao,3,150000,60000,0902222222,secret_beta,note2
DH03,2026-05-03,CN_HN,Bac xiu,1,50000,20000,0903333333,secret_gamma,note3
        """,
    )
    policy_v2 = policy_v1.model_copy(
        update={
            "policy_version": "rbac-v2",
            "classifications": [
                c.model_copy(update={"tags": ["financial_margin"]})
                if c.column_name == "doanh_thu"
                else c
                for c in policy_v1.classifications
            ],
        }
    )
    snap2, _ = pipe.ingest_files(
        workspace_id="ws_rbac",
        input_files=[("ban_hang.csv", f2)],
        ingest_mode="full_replace",
        rbac_policy=policy_v2,
    )
    # Drifted column `ghi_chu_moi` (not in classifications at all) MUST be hidden from operator!
    op_db_2 = pipe.object_store.resolve_path(snap2.role_duckdb_keys["operator"])
    r_drift = execute_duckdb_readonly(
        op_db_2,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'ban_hang'",
    )
    assert r_drift.ok
    op2_cols = {r[0] for r in r_drift.rows}
    assert "doanh_thu" not in op2_cols
    assert "ghi_chu_moi" not in op2_cols

    # Now ROLL BACK data from snap2 -> snap1 under CURRENT `policy_v2`!
    rolled = pipe.rollback_workspace(
        workspace_id="ws_rbac",
        target_snapshot_id=snap1.snapshot_id,
        current_rbac_policy=policy_v2,
        reason="bad_batch_rollback",
    )
    assert rolled.snapshot_id == snap1.snapshot_id
    assert rolled.rbac_policy_version == "rbac-v2"
    op_db_rolled = pipe.object_store.resolve_path(rolled.role_duckdb_keys["operator"])
    # Data reverted to 2 rows (snap1), AND `doanh_thu` stays PHYSICALLY ABSENT (revoked permission NOT restored!)
    r_rolled_rows = execute_duckdb_readonly(op_db_rolled, "SELECT COUNT(*) FROM ban_hang")
    assert r_rolled_rows.ok and r_rolled_rows.rows == [[2]]
    r_rolled_cols = execute_duckdb_readonly(
        op_db_rolled,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'ban_hang'",
    )
    assert "doanh_thu" not in {r[0] for r in r_rolled_cols.rows}

    # Verify suggest_unreviewed_classifications ALWAYS defaults to `unreviewed`
    suggestions = suggest_unreviewed_classifications(snap1.silver_tables)
    assert len(suggestions) > 0
    assert all(s.review_status == "unreviewed" for s in suggestions)


# ---------------------------------------------------------------------------
# Invariant 3b: Reconciliation Gate detects tampering / RBAC leak
# ---------------------------------------------------------------------------
def test_reconciliation_detects_numeric_sum_drift_and_rbac_leak(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    f1 = _write_csv(
        tmp_path / "r1" / "sales.csv",
        """
ma_don,ngay,doanh_thu,gia_von
DH01,2026-06-01,100000,40000
DH02,2026-06-02,250000,90000
        """,
    )
    snap, _ = pipe.ingest_files(workspace_id="ws_recon", input_files=[("sales.csv", f1)])
    gold_path = pipe.object_store.resolve_path(snap.gold_duckdb_key)

    # 1. Tamper Gold DB numeric value directly -> Reconciliation MUST FAIL!
    tampered_gold = tmp_path / "tampered.duckdb"
    tampered_gold.write_bytes(gold_path.read_bytes())
    con = duckdb.connect(str(tampered_gold))
    con.execute("UPDATE sales SET doanh_thu = 999999 WHERE ma_don = 'DH01'")
    con.close()

    rep_num = reconcile_silver_and_gold(
        silver_tables=snap.silver_tables,
        object_store=pipe.object_store,
        gold_duckdb_path=tampered_gold,
    )
    assert rep_num.passed is False
    assert any("Numeric sum mismatch on 'sales.doanh_thu'" in f for f in rep_num.failures)

    # 2. Check RBAC leak detection when forbidden column exists in role DB
    rep_rbac = reconcile_silver_and_gold(
        silver_tables=snap.silver_tables,
        object_store=pipe.object_store,
        gold_duckdb_path=gold_path,
        role_db_paths={"operator": gold_path},
        role_restricted_columns={"operator": {"sales": {"gia_von"}}},
    )
    assert rep_rbac.passed is False
    assert any("rbac" in f.lower() and "gia_von" in f for f in rep_rbac.failures)


# ---------------------------------------------------------------------------
# Invariant 9: Cache Isolation by (role_id, rbac_policy_version, snapshot_id)
# ---------------------------------------------------------------------------
def test_cache_key_isolated_by_role_and_policy_version() -> None:
    cache = DeterministicQueryCache()
    k_owner = cache.make_key(
        workspace_id="ws1",
        snapshot_id="snap_1",
        question="Lợi nhuận tháng này?",
        as_of_date="2026-05-15",
        prompt_version="agent-v0.9",
        model_id="qwen/qwen4-35b-a3b",
        role_id="owner",
        rbac_policy_version="rbac-v1",
    )
    k_staff = cache.make_key(
        workspace_id="ws1",
        snapshot_id="snap_1",
        question="Lợi nhuận tháng này?",
        as_of_date="2026-05-15",
        prompt_version="agent-v0.9",
        model_id="qwen/qwen4-35b-a3b",
        role_id="operator",
        rbac_policy_version="rbac-v1",
    )
    k_owner_v2 = cache.make_key(
        workspace_id="ws1",
        snapshot_id="snap_1",
        question="Lợi nhuận tháng này?",
        as_of_date="2026-05-15",
        prompt_version="agent-v0.9",
        model_id="qwen/qwen4-35b-a3b",
        role_id="owner",
        rbac_policy_version="rbac-v2",
    )
    assert k_owner != k_staff
    assert k_owner != k_owner_v2
    owner_resp = AgentResponse(
        trace_id="tr_1",
        question_id="q1",
        workspace_id="ws1",
        snapshot_id="snap_1",
        status=ResponseStatus.ANSWERED,
        answer=TypedAnswer(value_type="number", value=500_000_000),
    )
    cache.put(k_owner, owner_resp)
    assert cache.get(k_staff) is None
    assert cache.get(k_owner_v2) is None
    assert cache.get(k_owner).answer.value == 500_000_000


# ---------------------------------------------------------------------------
# Ops: Backup -> GDPR Purge -> Restore (SHA-256 tamper check), Backfill, Freshness SLA, Quarantine, SecretStr
# ---------------------------------------------------------------------------
def test_backup_purge_restore_backfill_sla_and_quarantine(tmp_path: Path) -> None:
    pipe = _make_pipeline(tmp_path)
    mem = AgentMemoryStore(tmp_path / ".datamate" / "memory.sqlite")
    mem.save_profile(WorkspaceProfile(workspace_id="ws_ops", business_rules=["Cà phê không tính phí ship"]))

    f1 = _write_csv(
        tmp_path / "ops" / "sales.csv",
        """
ma_don,ngay,san_pham,thanh_tien
DH01,2026-05-10,Ca phe,50000
DH02,2026-05-12,Tra sua,45000
        """,
    )
    snap1, _ = pipe.ingest_files(workspace_id="ws_ops", input_files=[("sales.csv", f1)])

    # Freshness SLA check: healthy at 2026-05-14 (2d <= 3d), stale at 2026-05-20 (8d > 3d)
    sla_ok = check_data_freshness_sla(
        pipeline=pipe, workspace_id="ws_ops", reference_date="2026-05-14", sla_threshold_days=3
    )
    assert sla_ok.status == "healthy" and sla_ok.staleness_days == 2
    sla_stale = check_data_freshness_sla(
        pipeline=pipe, workspace_id="ws_ops", reference_date="2026-05-20", sla_threshold_days=3
    )
    assert sla_stale.status == "stale_warning" and sla_stale.staleness_days == 8

    # Quarantine inspector runs cleanly
    assert inspect_quarantine_rows(pipeline=pipe, workspace_id="ws_ops") == []

    # Bronze Backfill creates a fresh published snapshot directly from immutable Bronze
    snap_bf, _ = backfill_workspace_from_bronze(pipeline=pipe, workspace_id="ws_ops")
    assert snap_bf.snapshot_id != snap1.snapshot_id
    assert pipe.catalog_store.get_active_snapshot("ws_ops")["snapshot_id"] == snap_bf.snapshot_id

    # Export Backup -> GDPR Purge -> Verify ZERO residue -> Restore -> Verify Data intact
    backup_file = tmp_path / "backups" / "ws_ops.tar.gz"
    exp = export_workspace_backup(
        workspace_id="ws_ops",
        object_store=pipe.object_store,
        catalog_store=pipe.catalog_store,
        memory_store=mem,
        output_tar_gz=backup_file,
    )
    assert exp["object_count"] > 0

    purged = purge_workspace_data(
        workspace_id="ws_ops",
        object_store=pipe.object_store,
        catalog_store=pipe.catalog_store,
        memory_store=mem,
    )
    assert purged["deleted_objects"] == exp["object_count"]
    assert pipe.object_store.list_prefix("workspaces/ws_ops") == []
    assert pipe.catalog_store.get_active_snapshot("ws_ops") is None
    assert pipe.catalog_store.list_snapshots("ws_ops") == []
    assert mem.get_profile("ws_ops") is None

    # Restore from backup
    restored = restore_workspace_backup(
        backup_tar_gz=backup_file,
        object_store=pipe.object_store,
        catalog_store=pipe.catalog_store,
        memory_store=mem,
    )
    assert restored["restored_objects"] == exp["object_count"]
    assert pipe.catalog_store.get_active_snapshot("ws_ops")["snapshot_id"] == snap_bf.snapshot_id
    assert mem.get_profile("ws_ops").business_rules == ["Cà phê không tính phí ship"]

    # Tampered backup archive MUST be rejected by SHA-256 verification!
    tampered_tar = tmp_path / "backups" / "tampered.tar.gz"
    with tarfile.open(backup_file, "r:gz") as src_tf, tarfile.open(tampered_tar, "w:gz") as dst_tf:
        tampered_once = False
        for m in src_tf.getmembers():
            data = src_tf.extractfile(m).read()
            if m.name.startswith("objects/") and not tampered_once:
                data = data + b"CORRUPTED"
                tampered_once = True
            info = tarfile.TarInfo(name=m.name)
            info.size = len(data)
            dst_tf.addfile(info, io.BytesIO(data))

    with pytest.raises(ValueError, match="Checksum mismatch"):
        restore_workspace_backup(
            backup_tar_gz=tampered_tar,
            object_store=pipe.object_store,
            catalog_store=pipe.catalog_store,
        )


def test_secret_str_never_leaks_and_s3_object_store_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATAMATE_STORAGE_BACKEND", "s3")
    monkeypatch.setenv("DATAMATE_S3_ACCESS_KEY", "super-secret-ak-123")
    monkeypatch.setenv("DATAMATE_S3_SECRET_KEY", "super-secret-sk-456")
    monkeypatch.setenv("DATAMATE_POSTGRES_DSN", "postgresql://u:super-secret-pg@localhost/db")
    monkeypatch.setenv("DATAMATE_LLM_API_KEY", "super-secret-llm-789")

    cfg = DataMateConfig.from_env()
    dumped = repr(cfg) + str(cfg)
    assert "super-secret-ak-123" not in dumped
    assert "super-secret-sk-456" not in dumped
    assert "super-secret-pg" not in dumped
    assert "super-secret-llm-789" not in dumped

    # Contract test for S3ObjectStore using an in-memory fake S3 client
    class _FakeS3:
        def __init__(self) -> None:
            self.buckets: dict[str, dict[str, bytes]] = {}

        def head_bucket(self, Bucket: str) -> dict[str, Any]:
            if Bucket not in self.buckets:
                raise RuntimeError("NoSuchBucket")
            return {}

        def create_bucket(self, Bucket: str) -> dict[str, Any]:
            self.buckets.setdefault(Bucket, {})
            return {}

        def put_object(self, Bucket: str, Key: str, Body: Any, Metadata: Any = None) -> dict[str, Any]:
            raw = Body if isinstance(Body, (bytes, bytearray)) else Body.read()
            self.buckets[Bucket][Key] = bytes(raw)
            return {}

        def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            return {"Body": io.BytesIO(self.buckets[Bucket][Key])}

        def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            if Key not in self.buckets.get(Bucket, {}):
                raise RuntimeError("404")
            return {}

        def list_objects_v2(self, Bucket: str, Prefix: str = "", **kwargs: Any) -> dict[str, Any]:
            matched = [{"Key": k} for k in sorted(self.buckets.get(Bucket, {})) if k.startswith(Prefix)]
            return {"Contents": matched, "IsTruncated": False}

        def delete_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            self.buckets.get(Bucket, {}).pop(Key, None)
            return {}

        def delete_objects(self, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
            for obj in Delete.get("Objects", []):
                self.buckets.get(Bucket, {}).pop(obj["Key"], None)
            return {}

    s3 = S3ObjectStore(bucket="test-bucket", cache_dir=tmp_path / "s3_cache", client=_FakeS3())
    sha = s3.put_bytes("workspaces/w1/bronze/a.csv", b"a,b\n1,2\n")
    assert len(sha) == 64
    assert s3.exists("workspaces/w1/bronze/a.csv")
    assert s3.get_bytes("workspaces/w1/bronze/a.csv") == b"a,b\n1,2\n"
    assert s3.resolve_path("workspaces/w1/bronze/a.csv").read_bytes() == b"a,b\n1,2\n"
    assert s3.list_prefix("workspaces/w1") == ["workspaces/w1/bronze/a.csv"]
    with pytest.raises(ValueError, match="Path traversal"):
        s3.put_bytes("../escape.txt", b"bad")
    assert s3.delete_prefix("workspaces/w1") == 1
    assert not s3.exists("workspaces/w1/bronze/a.csv")
