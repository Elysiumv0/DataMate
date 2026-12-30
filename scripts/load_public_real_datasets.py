"""Download and ingest real public datasets (Northwind SQLite ERP + UCI Online Retail 541k rows)
into DataMate's local `.datamate` workspace store with RBAC policies, RLS demo accounts, and Dashboard pins.

Usage:
    python scripts/load_public_real_datasets.py --download-only
    python scripts/load_public_real_datasets.py --ingest-only
    python scripts/load_public_real_datasets.py
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb
import httpx

from datamate.core.config import DataMateConfig
from datamate.infra.auth.service import AuthService
from datamate.infra.memory.store import AgentMemoryStore, DashboardPin
from datamate.infra.storage import build_catalog_store, build_object_store
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import (
    ColumnClassification,
    RolePolicy,
    WorkspaceRBACPolicy,
    suggest_unreviewed_classifications,
)

NORTHWIND_URL = "https://raw.githubusercontent.com/jpwhite3/northwind-SQLite3/main/dist/northwind.db"
ONLINE_RETAIL_URL = (
    "https://raw.githubusercontent.com/databricks/Spark-The-Definitive-Guide/"
    "4ba5601eb9b9aed1d01ab79775e3af228216ff6f/data/retail-data/all/online-retail-dataset.csv"
)


def download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.is_file() and dest.stat().st_size > 10_000:
        print(f"[skip] Already downloaded: {dest} ({dest.stat().st_size:,} bytes)")
        return
    print(f"[download] Fetching {url} -> {dest} ...")
    t0 = time.perf_counter()
    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            tmp = dest.with_suffix(dest.suffix + ".part")
            with open(tmp, "wb") as f:
                for chunk in resp.iter_bytes(chunk_size=1024 * 256):
                    f.write(chunk)
            tmp.replace(dest)
    print(f"[ok] Downloaded {dest.name} ({dest.stat().st_size:,} bytes in {time.perf_counter() - t0:.1f}s)")


def _approve_suggested_policy(workspace_id: str, pipeline: IngestPipeline) -> WorkspaceRBACPolicy:
    active = pipeline.catalog_store.get_active_snapshot(workspace_id)
    assert active is not None
    from datamate.core.contracts.data import SnapshotManifest

    manifest = SnapshotManifest.model_validate(active["manifest"])
    suggested = suggest_unreviewed_classifications(manifest.silver_tables)
    approved = [
        ColumnClassification(
            table_name=c.table_name,
            column_name=c.column_name,
            tags=c.tags,
            review_status="approved",
        )
        for c in suggested
    ]
    return WorkspaceRBACPolicy(
        workspace_id=workspace_id,
        policy_version="rbac-public-v1",
        classifications=approved,
        roles=[
            RolePolicy(
                role_id="owner",
                is_owner=True,
                allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
            ),
            RolePolicy(role_id="analyst", is_owner=False, allowed_tags=["public_ops", "financial_sensitive"]),
            RolePolicy(role_id="operator", is_owner=False, allowed_tags=["public_ops"]),
        ],
    )


def ingest_real_workspaces(raw_dir: Path) -> None:
    cfg = DataMateConfig.from_env()
    pipeline = IngestPipeline(
        config=cfg,
        object_store=build_object_store(cfg),
        catalog_store=build_catalog_store(cfg),
    )
    auth = AuthService(cfg.data_root / "auth.sqlite")
    mem = AgentMemoryStore(cfg.data_root / "memory.sqlite")

    # 1. Workspace: retail_500k (UCI Online Retail ~541k real UK transactions)
    retail_csv = raw_dir / "online_retail.csv"
    if retail_csv.is_file():
        print("\n=== Ingesting workspace 'retail_500k' (UCI Online Retail ~541k rows) ===")
        t0 = time.perf_counter()
        manifest, dq = pipeline.ingest_files(
            workspace_id="retail_500k",
            input_files=[("online_retail.csv", retail_csv)],
            ingest_mode="full_replace",
            force_reingest=True,
        )
        policy = _approve_suggested_policy("retail_500k", pipeline)
        apply_res = pipeline.apply_rbac_policy(workspace_id="retail_500k", policy=policy)
        elapsed = time.perf_counter() - t0
        print(
            f"[retail_500k READY] snapshot={manifest.snapshot_id} | "
            f"silver_rows={dq.total_silver_rows:,} | quarantine={dq.total_quarantined_rows:,} | "
            f"roles={apply_res['roles_materialized']} | elapsed={elapsed:.2f}s"
        )

        auth.ensure_seed_account(
            workspace_id="retail_500k",
            workspace_name="UCI Online Retail (541k giao dịch thật)",
            email="owner@retail.local",
            password="datamate123",
            display_name="Owner — Online Retail 541k",
            role_id="owner",
            is_owner=True,
            allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
            can_approve_workspace_rules=True,
            ui_can_view_sql=True,
        )
        auth.ensure_seed_account(
            workspace_id="retail_500k",
            workspace_name="UCI Online Retail (541k giao dịch thật)",
            email="uk@retail.local",
            password="datamate123",
            display_name="UK Manager (RLS country=United Kingdom)",
            role_id="operator",
            is_owner=False,
            allowed_tags=["public_ops"],
            row_filters={"country": ["United Kingdom"]},
            can_approve_workspace_rules=False,
            ui_can_view_sql=False,
        )

        # Inspect actual column names for pins
        gold_path = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)
        con = duckdb.connect(str(gold_path), read_only=True)
        try:
            cols = [str(r[1]) for r in con.execute('PRAGMA table_info("online_retail")').fetchall()]
            print(f"[retail_500k] columns={cols}")
            # Quick benchmark on 532k+ rows
            qt0 = time.perf_counter()
            top_c = con.execute(
                "SELECT country, ROUND(SUM(quantity * unit_price), 2) AS revenue "
                "FROM online_retail WHERE quantity > 0 GROUP BY country ORDER BY revenue DESC LIMIT 10"
            ).fetchall()
            q_ms = (time.perf_counter() - qt0) * 1000
            print(f"[retail_500k] Top-10 country revenue query on {dq.total_silver_rows:,} rows: {q_ms:.1f} ms | #1={top_c[0]}")
            # Inspect top quarantine reasons if any
            if manifest.silver_tables and manifest.silver_tables[0].quarantine_object_key:
                q_path = pipeline.object_store.resolve_path(manifest.silver_tables[0].quarantine_object_key)
                qcon = duckdb.connect(":memory:")
                try:
                    esc = str(q_path).replace("'", "''")
                    reasons = qcon.execute(
                        f"SELECT _dm_quarantine_reason, COUNT(*) AS cnt FROM read_parquet('{esc}') GROUP BY 1 ORDER BY 2 DESC LIMIT 5"
                    ).fetchall()
                    print(f"[retail_500k] top quarantine reasons: {reasons}")
                finally:
                    qcon.close()
        finally:
            con.close()

        mem.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_retail_top_countries",
                workspace_id="retail_500k",
                created_by="system",
                title="Top 10 quốc gia theo doanh thu (532k+ dòng)",
                question="Top 10 quốc gia có doanh thu cao nhất",
                verified_sql=(
                    "SELECT country, ROUND(SUM(quantity * unit_price), 2) AS revenue "
                    "FROM online_retail WHERE quantity > 0 GROUP BY country ORDER BY revenue DESC LIMIT 10"
                ),
                chart_type="bar",
                unit="GBP",
            )
        )
        mem.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_retail_monthly_rev",
                workspace_id="retail_500k",
                created_by="system",
                title="Doanh thu thuần theo tháng",
                question="Doanh thu thuần theo từng tháng",
                verified_sql=(
                    "SELECT strftime(invoice_date, '%Y-%m') AS ym, ROUND(SUM(quantity * unit_price), 2) AS net_revenue "
                    "FROM online_retail WHERE invoice_date IS NOT NULL GROUP BY ym ORDER BY ym"
                ),
                chart_type="line",
                unit="GBP",
            )
        )
        mem.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_retail_cancel_rate",
                workspace_id="retail_500k",
                created_by="system",
                title="Tỷ lệ hóa đơn hủy (mã C) %",
                question="Tỷ lệ hóa đơn hủy là bao nhiêu %?",
                verified_sql=(
                    "SELECT ROUND(100.0 * COUNT(DISTINCT CASE WHEN invoice_no LIKE 'C%' THEN invoice_no END) "
                    "/ NULLIF(COUNT(DISTINCT invoice_no), 0), 2) AS cancel_pct FROM online_retail"
                ),
                chart_type="kpi",
                unit="%",
            )
        )

    # 2. Workspace: northwind_erp (Multi-table SQLite ERP database!)
    nw_db = raw_dir / "northwind.db"
    if nw_db.is_file():
        print("\n=== Ingesting workspace 'northwind_erp' (Northwind SQLite multi-table ERP) ===")
        t0 = time.perf_counter()
        manifest, dq = pipeline.ingest_files(
            workspace_id="northwind_erp",
            input_files=[("northwind.db", nw_db)],
            ingest_mode="full_replace",
        )
        policy = _approve_suggested_policy("northwind_erp", pipeline)
        apply_res = pipeline.apply_rbac_policy(workspace_id="northwind_erp", policy=policy)
        elapsed = time.perf_counter() - t0
        print(
            f"[northwind_erp READY] snapshot={manifest.snapshot_id} | "
            f"tables={len(manifest.silver_tables)} | silver_rows={dq.total_silver_rows:,} | "
            f"quarantine={dq.total_quarantined_rows:,} | relationships={manifest.relationship_count} | "
            f"elapsed={elapsed:.2f}s"
        )
        print("[northwind_erp] tables:", [(t.table_name, t.row_count) for t in manifest.silver_tables])

        auth.ensure_seed_account(
            workspace_id="northwind_erp",
            workspace_name="Northwind ERP (Multi-Table SQLite)",
            email="owner@northwind.local",
            password="datamate123",
            display_name="Owner — Northwind ERP",
            role_id="owner",
            is_owner=True,
            allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
            can_approve_workspace_rules=True,
            ui_can_view_sql=True,
        )
        auth.ensure_seed_account(
            workspace_id="northwind_erp",
            workspace_name="Northwind ERP (Multi-Table SQLite)",
            email="staff@northwind.local",
            password="datamate123",
            display_name="Sales Operator — Northwind",
            role_id="operator",
            is_owner=False,
            allowed_tags=["public_ops"],
            can_approve_workspace_rules=False,
            ui_can_view_sql=False,
        )

        # Benchmark multi-table 3-way JOIN across 609k order_details rows & seed Dashboard pins
        nw_gold = pipeline.object_store.resolve_path(manifest.gold_duckdb_key)
        ncon = duckdb.connect(str(nw_gold), read_only=True)
        try:
            nt0 = time.perf_counter()
            cat_rev = ncon.execute(
                "SELECT c.category_name, ROUND(SUM(od.unit_price * od.quantity * (1 - od.discount)), 2) AS net_rev "
                "FROM order_details od "
                "JOIN products p ON od.product_id = p.product_id "
                "JOIN categories c ON p.category_id = c.category_id "
                "GROUP BY c.category_name ORDER BY net_rev DESC"
            ).fetchall()
            n_ms = (time.perf_counter() - nt0) * 1000
            print(f"[northwind_erp] 3-table JOIN on 609,283 rows: {n_ms:.1f} ms | #1={cat_rev[0]}")
        finally:
            ncon.close()

        mem.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_nw_cat_rev",
                workspace_id="northwind_erp",
                created_by="system",
                title="Doanh thu thuần theo danh mục (JOIN 3 bảng / 609k dòng)",
                question="Doanh thu thuần theo từng danh mục sản phẩm",
                verified_sql=(
                    "SELECT c.category_name, ROUND(SUM(od.unit_price * od.quantity * (1 - od.discount)), 2) AS net_rev "
                    "FROM order_details od "
                    "JOIN products p ON od.product_id = p.product_id "
                    "JOIN categories c ON p.category_id = c.category_id "
                    "GROUP BY c.category_name ORDER BY net_rev DESC"
                ),
                chart_type="bar",
                unit="USD",
            )
        )
        mem.save_dashboard_pin(
            DashboardPin(
                pin_id="pin_nw_top_customers",
                workspace_id="northwind_erp",
                created_by="system",
                title="Top 10 khách hàng doanh thu cao nhất",
                question="Top 10 khách hàng theo tổng giá trị đơn hàng",
                verified_sql=(
                    "SELECT cu.company_name, COUNT(DISTINCT o.order_id) AS orders, "
                    "ROUND(SUM(od.unit_price * od.quantity * (1 - od.discount)), 2) AS total_spend "
                    "FROM order_details od "
                    "JOIN orders o ON od.order_id = o.order_id "
                    "JOIN customers cu ON o.customer_id = cu.customer_id "
                    "GROUP BY cu.company_name ORDER BY total_spend DESC LIMIT 10"
                ),
                chart_type="table",
                unit="USD",
            )
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Download and ingest real public datasets into DataMate.")
    parser.add_argument("--download-only", action="store_true")
    parser.add_argument("--ingest-only", action="store_true")
    args = parser.parse_args()

    cfg = DataMateConfig.from_env()
    raw_dir = cfg.data_root / "raw_public"

    if not args.ingest_only:
        download_file(ONLINE_RETAIL_URL, raw_dir / "online_retail.csv")
        download_file(NORTHWIND_URL, raw_dir / "northwind.db")
    if not args.download_only:
        ingest_real_workspaces(raw_dir)


if __name__ == "__main__":
    main()
