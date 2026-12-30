"""End-to-End Tests for Package A (BI Daily Workflow) & Package B (Governance & Data Ops):
- Package A: Pin to Dashboard (0-LLM + RBAC/RLS isolation), Knowledge/VQR + Drift Auto-Check, Direct SQL Re-run.
- Package B: Connector Secret Encryption At-Rest, Sliding-Window Rate Limit (429), Quarantine Inspector + CSV Download,
  Approved Mart Builder (with TBAC taint inheritance), and Audit Log Viewer.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.core.config import DataMateConfig
from datamate.infra.auth.service import AuthService, CompositeUserResolver, JWTUserResolver
from datamate.infra.llm.client import ModelTurn
from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.security.audit import AuditLogStore
from datamate.infra.security.crypto import SecretBox, load_or_create_secret_box
from datamate.infra.security.ratelimit import SlidingWindowRateLimiter
from datamate.ingestion.connectors.manager import ConnectorManager
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.interfaces.api.app import create_app


class _NoopModelClient:
    model_id = "noop-model"

    def chat(self, messages, **kwargs):
        return ModelTurn(content='{"status":"abstained"}', tool_calls=[])


def _build_stack(tmp_path: Path, *, query_rl_per_min: int | None = None, monkeypatch=None):
    if query_rl_per_min is not None and monkeypatch is not None:
        monkeypatch.setenv("DATAMATE_RATE_LIMIT_QUERY_PER_MIN", str(query_rl_per_min))
    cfg = DataMateConfig(data_root=tmp_path / "dm_ab")
    pipeline = IngestPipeline(config=cfg)
    mem = AgentMemoryStore(cfg.data_root / "memory.sqlite")
    auth = AuthService(cfg.data_root / "auth.sqlite")
    audit = AuditLogStore(cfg.data_root / "audit.sqlite")
    queue = AsyncIngestQueue(pipeline, max_workers=2)
    conn_mgr = ConnectorManager(cfg.data_root / "connectors.sqlite", queue)
    agent = DataMateAgent(
        model_client=_NoopModelClient(),
        memory_store=mem,
        config=AgentConfig(enable_query_cache=False, enable_evaluator_optimizer=False),
    )
    app = create_app(
        pipeline=pipeline,
        agent=agent,
        user_resolver=CompositeUserResolver([JWTUserResolver(auth, catalog_store=pipeline.catalog_store)]),
        auth_service=auth,
        ingest_queue=queue,
        connector_manager=conn_mgr,
        audit_store=audit,
        rate_limiter=SlidingWindowRateLimiter(enabled=True),
    )
    return app, cfg, queue, conn_mgr


def test_secretbox_encrypt_decrypt_and_tamper_detection(tmp_path: Path) -> None:
    box = load_or_create_secret_box(tmp_path)
    enc = box.encrypt("my-super-secret-token-999")
    assert enc.startswith("enc:v1:")
    assert "my-super-secret" not in enc
    assert box.decrypt(enc) == "my-super-secret-token-999"

    # Tampered ciphertext must fail authentication tag verification
    tampered = enc[:-4] + ("AAAA" if not enc.endswith("AAAA") else "BBBB")
    with pytest.raises(ValueError):
        box.decrypt(tampered)

    # Wrong key must also fail
    other_box = SecretBox(b"0" * 32)
    with pytest.raises(ValueError):
        other_box.decrypt(enc)


def test_package_a_and_b_full_workflow(tmp_path: Path, monkeypatch) -> None:
    app, cfg, queue, _ = _build_stack(tmp_path, query_rl_per_min=50, monkeypatch=monkeypatch)
    try:
        client = TestClient(app)

        # 1. Register Owner + Ingest CSV containing 1 dirty quarantined row + clean rows
        reg = client.post(
            "/v1/auth/register",
            json={
                "email": "boss@sme.vn",
                "password": "Password123!",
                "display_name": "Boss",
                "workspace_name": "SME Pro",
            },
        ).json()
        ws_id = reg["workspace"]["workspace_id"]
        owner_hdr = {"Authorization": f"Bearer {reg['access_token']}"}

        dirty_csv = (
            "ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von\n"
            "DH01,2026-01-05,CN_HN,Cà phê sữa,10,500000,200000\n"
            "DH02,2026-01-10,CN_HN,Trà đào,5,250000,100000\n"
            "DH03,2026-01-12,CN_HCM,Cà phê sữa,8,400000,160000\n"
            "DH04,2026-01-15,CN_HCM,Trà sữa,12,600000,240000\n"
            "DH05,2026-01-18,CN_HN,Trà đào,6,300000,120000\n"
            "DH06,2026-01-20,CN_HCM,Cà phê sữa,4,200000,80000\n"
            "DH07,2026-01-22,CN_HN,Trà sữa,5,250000,100000\n"
            "DH08,2026-01-25,CN_HCM,Trà đào,10,500000,200000\n"
            "DH_BAD,KHONG_PHAI_NGAY,CN_HN,Lỗi,abc_so,xyz_tien,10000\n"
        ).encode("utf-8")

        ing = client.post(
            f"/v1/workspaces/{ws_id}/ingest",
            headers=owner_hdr,
            files=[("files", ("ban_hang.csv", dirty_csv, "text/csv"))],
            data={"ingest_mode": "full_replace", "async_mode": "false"},
        )
        assert ing.status_code == 200, ing.text

        # Approve columns (keep `gia_von` financial_sensitive)
        pol = client.get(f"/v1/workspaces/{ws_id}/rbac-policy", headers=owner_hdr).json()["policy"]
        for c in pol["classifications"]:
            c["review_status"] = "approved"
            c["tags"] = ["financial_sensitive"] if c["column_name"] == "gia_von" else ["public_ops"]
        assert client.put(f"/v1/workspaces/{ws_id}/rbac-policy", headers=owner_hdr, json=pol).status_code == 200

        # Add HN Staff (operator, RLS chi_nhanh=['CN_HN'], ui_can_view_sql=False)
        client.post(
            f"/v1/workspaces/{ws_id}/members",
            headers=owner_hdr,
            json={
                "email": "hn@sme.vn",
                "display_name": "HN Staff",
                "password": "Password123!",
                "role_id": "operator",
                "row_filters": {"chi_nhanh": ["CN_HN"]},
                "ui_can_view_sql": False,
            },
        )
        staff_tok = client.post(
            "/v1/auth/login", json={"email": "hn@sme.vn", "password": "Password123!"}
        ).json()["access_token"]
        staff_hdr = {"Authorization": f"Bearer {staff_tok}"}

        # --- PACKAGE A1: Pin to Dashboard (Zero-LLM, RBAC + RLS Isolation) ---
        p1 = client.post(
            f"/v1/workspaces/{ws_id}/dashboard/pins",
            headers=owner_hdr,
            json={
                "title": "Doanh thu theo chi nhánh",
                "question": "Doanh thu theo chi nhánh",
                "verified_sql": "SELECT chi_nhanh, SUM(doanh_thu) AS dt FROM ban_hang GROUP BY chi_nhanh ORDER BY dt DESC",
                "chart_type": "bar",
                "unit": "VND",
            },
        )
        assert p1.status_code == 201, p1.text
        p2 = client.post(
            f"/v1/workspaces/{ws_id}/dashboard/pins",
            headers=owner_hdr,
            json={
                "title": "Tổng giá vốn nội bộ",
                "question": "Tổng giá vốn",
                "verified_sql": "SELECT SUM(gia_von) AS gv FROM ban_hang",
                "chart_type": "kpi",
                "unit": "VND",
            },
        )
        assert p2.status_code == 201, p2.text

        # Owner sees both cards succeed
        dash_owner = client.get(f"/v1/workspaces/{ws_id}/dashboard/pins?execute=true", headers=owner_hdr).json()
        assert len(dash_owner["pins"]) == 2
        assert all(item["result"]["ok"] for item in dash_owner["pins"])

        # HN Staff sees ONLY CN_HN on card 1, and card 2 (`gia_von`) is blocked_by_rbac=True!
        dash_staff = client.get(f"/v1/workspaces/{ws_id}/dashboard/pins?execute=true", headers=staff_hdr).json()
        by_title = {item["pin"]["title"]: item for item in dash_staff["pins"]}
        assert by_title["Doanh thu theo chi nhánh"]["result"]["ok"] is True
        assert by_title["Doanh thu theo chi nhánh"]["result"]["rows"] == [["CN_HN", 1300000]]
        assert by_title["Doanh thu theo chi nhánh"]["pin"]["verified_sql"] is None  # SQL hidden for staff!
        assert by_title["Tổng giá vốn nội bộ"]["result"]["ok"] is False
        assert by_title["Tổng giá vốn nội bộ"]["result"]["blocked_by_rbac"] is True

        # --- PACKAGE A2: Knowledge Profile + VQR CRUD + Automatic Drift Check ---
        prof_put = client.put(
            f"/v1/workspaces/{ws_id}/knowledge/profile",
            headers=owner_hdr,
            json={
                "business_rules": ["Lợi nhuận gộp = doanh_thu - gia_von"],
                "default_ranking_metric": "net_revenue",
                "exclude_cancelled_orders": True,
                "exclude_returned_orders": True,
            },
        )
        assert prof_put.status_code == 200
        assert prof_put.json()["profile"]["business_rules"] == ["Lợi nhuận gộp = doanh_thu - gia_von"]

        v_ok = client.post(
            f"/v1/workspaces/{ws_id}/knowledge/vqr",
            headers=owner_hdr,
            json={
                "question_pattern": "Tổng doanh thu",
                "verified_sql": "SELECT SUM(doanh_thu) FROM ban_hang",
                "domain": "revenue_sales",
            },
        )
        assert v_ok.status_code == 201
        v_bad = client.post(
            f"/v1/workspaces/{ws_id}/knowledge/vqr",
            headers=owner_hdr,
            json={
                "question_pattern": "Cột đã bị đổi tên",
                "verified_sql": "SELECT SUM(cot_khong_ton_tai) FROM ban_hang",
                "domain": "revenue_sales",
            },
        )
        assert v_bad.status_code == 201

        drift = client.post(f"/v1/workspaces/{ws_id}/knowledge/vqr/check-drift", headers=owner_hdr)
        assert drift.status_code == 200
        ddata = drift.json()
        assert ddata["checked"] == 2
        assert ddata["passed"] == 1
        assert ddata["broken"] == 1

        # --- PACKAGE A3: Direct Read-Only SQL Re-run ---
        sql_ok = client.post(
            f"/v1/workspaces/{ws_id}/sql/execute",
            headers=owner_hdr,
            json={"sql": "SELECT COUNT(*) AS cnt FROM ban_hang"},
        )
        assert sql_ok.status_code == 200
        assert sql_ok.json()["rows"] == [[8]]
        # Staff without ui_can_view_sql denied (403)
        assert client.post(
            f"/v1/workspaces/{ws_id}/sql/execute",
            headers=staff_hdr,
            json={"sql": "SELECT COUNT(*) FROM ban_hang"},
        ).status_code == 403

        # --- PACKAGE B1: Quarantine Inspector & UTF-8 BOM CSV Download ---
        q_res = client.get(f"/v1/workspaces/{ws_id}/quarantine", headers=owner_hdr)
        assert q_res.status_code == 200, q_res.text
        qdata = q_res.json()
        assert qdata["total_quarantined_rows"] == 1
        assert qdata["tables"][0]["table_name"] == "ban_hang"
        assert "_dm_quarantine_reason" in qdata["tables"][0]["columns"]

        q_dl = client.get(f"/v1/workspaces/{ws_id}/quarantine/ban_hang/download", headers=owner_hdr)
        assert q_dl.status_code == 200
        assert q_dl.content.startswith(b"\xef\xbb\xbf")  # UTF-8 BOM for Excel!
        assert "DH_BAD" in q_dl.content.decode("utf-8-sig")

        # --- PACKAGE B2: Approved Mart Builder + TBAC Taint Inheritance ---
        m_pub = client.post(
            f"/v1/workspaces/{ws_id}/marts",
            headers=owner_hdr,
            json={
                "mart_name": "mart_doanh_thu_chi_nhanh",
                "sql": "SELECT chi_nhanh, SUM(doanh_thu) AS tong_dt FROM ban_hang GROUP BY chi_nhanh",
                "source_columns": [["ban_hang", "chi_nhanh"], ["ban_hang", "doanh_thu"]],
                "description": "Mart vận hành chung",
            },
        )
        assert m_pub.status_code == 201, m_pub.text

        m_fin = client.post(
            f"/v1/workspaces/{ws_id}/marts",
            headers=owner_hdr,
            json={
                "mart_name": "mart_loi_nhuan_noi_bo",
                "sql": "SELECT chi_nhanh, SUM(doanh_thu - gia_von) AS lai_gop FROM ban_hang GROUP BY chi_nhanh",
                "source_columns": [["ban_hang", "chi_nhanh"], ["ban_hang", "doanh_thu"], ["ban_hang", "gia_von"]],
                "description": "Mart lợi nhuận nhạy cảm",
            },
        )
        assert m_fin.status_code == 201, m_fin.text

        # Staff CAN preview public mart (RLS filtered to CN_HN!), CANNOT see financial mart!
        assert client.get(
            f"/v1/workspaces/{ws_id}/tables/mart_doanh_thu_chi_nhanh/preview", headers=staff_hdr
        ).status_code == 200
        assert client.get(
            f"/v1/workspaces/{ws_id}/tables/mart_loi_nhuan_noi_bo/preview", headers=staff_hdr
        ).status_code == 404

        # --- PACKAGE B3: Connector Secret Encryption At-Rest in SQLite ---
        c_kv = client.post(
            f"/v1/workspaces/{ws_id}/connectors",
            headers=owner_hdr,
            json={
                "name": "KiotViet Encrypted",
                "kind": "kiotviet",
                "config": {
                    "retailer": "myshop",
                    "client_id": "cid_1",
                    "client_secret": "PLAIN_SECRET_MUST_NOT_BE_ON_DISK",
                },
            },
        )
        assert c_kv.status_code == 201
        con = sqlite3.connect(cfg.data_root / "connectors.sqlite")
        raw_cfg = con.execute("SELECT config_json FROM workspace_connectors").fetchone()[0]
        con.close()
        assert "PLAIN_SECRET_MUST_NOT_BE_ON_DISK" not in raw_cfg
        assert "enc:v1:" in raw_cfg

        # --- PACKAGE B4: Audit Log Viewer ---
        aud = client.get(f"/v1/workspaces/{ws_id}/audit-logs", headers=owner_hdr)
        assert aud.status_code == 200
        actions = {e["action"] for e in aud.json()["events"]}
        assert {"auth_register", "dashboard_pin_create", "dashboard_refresh", "sql_execute", "mart_save", "vqr_drift_check"} <= actions
        assert client.get(f"/v1/workspaces/{ws_id}/audit-logs", headers=staff_hdr).status_code == 403

        # --- PROACTIVE WATCHDOG AGENT (RBAC + RLS Isolated) ---
        w_owner = client.post(
            f"/v1/workspaces/{ws_id}/insights/run",
            headers=owner_hdr,
            json={"mode": "scan_only", "max_signals": 5},
        )
        assert w_owner.status_code == 200, w_owner.text
        w_rep = w_owner.json()["report"]
        assert w_rep["workspace_id"] == ws_id
        assert w_rep["scan_ms"] >= 0

        # Staff Watchdog run is persisted separately under staff role + RLS and strips SQL
        w_staff = client.post(
            f"/v1/workspaces/{ws_id}/insights/run",
            headers=staff_hdr,
            json={"mode": "scan_only", "max_signals": 5},
        )
        assert w_staff.status_code == 200, w_staff.text
        st_latest = client.get(f"/v1/workspaces/{ws_id}/insights", headers=staff_hdr)
        assert st_latest.status_code == 200
        st_rep = st_latest.json()["report"]
        assert st_rep["role_id"] == "operator"
        for ins in st_rep["insights"]:
            assert ins["verified_sql"] is None
    finally:
        queue.shutdown(wait=True)


def test_rate_limiter_enforces_429(tmp_path: Path, monkeypatch) -> None:
    app, _, queue, _ = _build_stack(tmp_path, query_rl_per_min=2, monkeypatch=monkeypatch)
    try:
        client = TestClient(app)
        reg = client.post(
            "/v1/auth/register",
            json={"email": "rl@sme.vn", "password": "Password123!", "display_name": "RL"},
        ).json()
        ws_id = reg["workspace"]["workspace_id"]
        hdr = {"Authorization": f"Bearer {reg['access_token']}"}
        client.post(
            f"/v1/workspaces/{ws_id}/ingest",
            headers=hdr,
            files=[("files", ("t.csv", b"a,b\n1,2\n", "text/csv"))],
            data={"ingest_mode": "full_replace", "async_mode": "false"},
        )
        assert client.post(f"/v1/workspaces/{ws_id}/sql/execute", headers=hdr, json={"sql": "SELECT 1"}).status_code == 200
        assert client.post(f"/v1/workspaces/{ws_id}/sql/execute", headers=hdr, json={"sql": "SELECT 1"}).status_code == 200
        r3 = client.post(f"/v1/workspaces/{ws_id}/sql/execute", headers=hdr, json={"sql": "SELECT 1"})
        assert r3.status_code == 429
        assert "retry-after" in {k.lower() for k in r3.headers.keys()}
    finally:
        queue.shutdown(wait=True)
