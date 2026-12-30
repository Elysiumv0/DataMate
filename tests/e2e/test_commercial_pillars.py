"""End-to-End Tests for the 3 Commercial Beta Pillars:
1. Product Layer: Self-hosted Auth (scrypt + HS256 JWT), Conversation History CRUD, Team & Live RBAC/RLS Rebuild.
2. Operations Layer: Async Ingest Queue (202 Accepted + Polling), Hard SQL Timeout, Physical CROSS JOIN Guard.
3. Convenience Layer: Google Sheets Live Sync + KiotViet & Sapo POS Connectors (mocked HTTP transport).
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.tools.sandbox import execute_duckdb_readonly
from datamate.core.config import DataMateConfig
from datamate.infra.auth.service import AuthService, CompositeUserResolver, JWTUserResolver
from datamate.infra.llm.client import ModelTurn, ToolCall
from datamate.infra.memory.store import AgentMemoryStore
from datamate.ingestion.connectors.google_sheets import GoogleSheetsConnector, parse_google_sheet_url
from datamate.ingestion.connectors.manager import ConnectorManager
from datamate.ingestion.connectors.vietnam_pos import KiotVietConnector, SapoConnector
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.ingestion.rbac import ColumnClassification, RolePolicy, WorkspaceRBACPolicy
from datamate.interfaces.api.app import create_app


class _StubModelClient:
    """Deterministic 2-step SQL + JSON answer stub for fast offline E2E verification."""

    model_id = "stub-model"

    def __init__(self) -> None:
        self.calls = 0

    def chat(self, messages, *, tools=None, temperature=0.0, max_tokens=2048, **kwargs):
        self.calls += 1
        has_tool_result = any(m.get("role") == "tool" for m in messages)
        if not has_tool_result:
            return ModelTurn(
                content="",
                tool_calls=[
                    ToolCall(
                        id=f"tc_{self.calls}",
                        name="run_duckdb_sql",
                        arguments={"sql": "SELECT SUM(doanh_thu) AS total_rev FROM ban_hang"},
                    )
                ],
                tokens_in=100,
                tokens_out=40,
            )
        # Extract numeric answer from tool output
        val = 0
        for m in reversed(messages):
            if m.get("role") == "tool":
                obs = json.loads(m["content"])
                if obs.get("ok") and obs.get("rows"):
                    val = obs["rows"][0][0]
                    break
        payload = {
            "status": "answered",
            "answer": {
                "value_type": "number",
                "value": val,
                "unit": "VND",
                "formatted": f"{val:,.0f} VND",
            },
            "answer_text": f"Tổng doanh thu là {val:,.0f} VND.",
            "evidence": {
                "engine": "duckdb_sql",
                "code": "SELECT SUM(doanh_thu) AS total_rev FROM ban_hang",
                "tables_used": ["ban_hang"],
            },
        }
        return ModelTurn(
            content=json.dumps(payload, ensure_ascii=False),
            tool_calls=[],
            tokens_in=120,
            tokens_out=60,
        )


def _build_test_stack(tmp_path: Path, connectors: dict | None = None):
    cfg = DataMateConfig(data_root=tmp_path / "dm_data")
    pipeline = IngestPipeline(config=cfg)
    mem = AgentMemoryStore(cfg.data_root / "memory.sqlite")
    auth = AuthService(cfg.data_root / "auth.sqlite")
    queue = AsyncIngestQueue(pipeline, max_workers=2)
    conn_mgr = ConnectorManager(cfg.data_root / "connectors.sqlite", queue, connectors=connectors)
    agent = DataMateAgent(
        model_client=_StubModelClient(),
        memory_store=mem,
        config=AgentConfig(enable_query_cache=False, enable_evaluator_optimizer=False),
    )
    resolver = CompositeUserResolver([JWTUserResolver(auth, catalog_store=pipeline.catalog_store)])
    app = create_app(
        pipeline=pipeline,
        agent=agent,
        user_resolver=resolver,
        auth_service=auth,
        ingest_queue=queue,
        connector_manager=conn_mgr,
    )
    return app, pipeline, auth, queue, conn_mgr


def _sample_csv_bytes() -> bytes:
    return (
        "ma_don,ngay,chi_nhanh,san_pham,so_luong,doanh_thu,gia_von\n"
        "DH01,2026-01-05,CN_HN,Cà phê sữa,10,500000,200000\n"
        "DH02,2026-01-12,CN_HCM,Trà đào,8,400000,150000\n"
    ).encode("utf-8")


# --- Pillar 1: Auth, Team/RLS, Live RBAC Rebuild & Persistent Chat History ---


def test_auth_team_rls_rbac_and_conversation_history(tmp_path: Path) -> None:
    app, _, _, queue, _ = _build_test_stack(tmp_path)
    try:
        client = TestClient(app)

        # 1. Register new Owner + Workspace
        reg = client.post(
            "/v1/auth/register",
            json={
                "email": "chu.shop@example.vn",
                "password": "StrongPassword123",
                "display_name": "Chủ Shop",
                "workspace_name": "Cà Phê Test",
            },
        )
        assert reg.status_code == 200, reg.text
        reg_data = reg.json()
        owner_tok = reg_data["access_token"]
        ws_id = reg_data["workspace"]["workspace_id"]
        owner_hdr = {"Authorization": f"Bearer {owner_tok}"}

        # Wrong password rejected
        bad_login = client.post(
            "/v1/auth/login",
            json={"email": "chu.shop@example.vn", "password": "wrong-password"},
        )
        assert bad_login.status_code == 401

        # 2. Async Ingest via Queue (202 Accepted -> Poll until READY)
        up = client.post(
            f"/v1/workspaces/{ws_id}/ingest",
            headers=owner_hdr,
            files=[("files", ("ban_hang.csv", _sample_csv_bytes(), "text/csv"))],
            data={"ingest_mode": "full_replace", "async_mode": "true"},
        )
        assert up.status_code == 202, up.text
        job_id = up.json()["job_id"]
        state = "QUEUED"
        for _ in range(50):
            jr = client.get(f"/v1/workspaces/{ws_id}/jobs/{job_id}", headers=owner_hdr)
            assert jr.status_code == 200
            state = jr.json()["job"]["state"]
            if state in ("READY", "FAILED"):
                break
            time.sleep(0.05)
        assert state == "READY"

        # 3. Inspect discovered columns (fail-closed unreviewed by default) & approve RBAC policy live!
        pol_get = client.get(f"/v1/workspaces/{ws_id}/rbac-policy", headers=owner_hdr)
        assert pol_get.status_code == 200
        policy = pol_get.json()["policy"]
        assert all(c["review_status"] == "unreviewed" for c in policy["classifications"])

        # Approve all columns except `gia_von` (keep `gia_von` as financial_sensitive)
        for c in policy["classifications"]:
            c["review_status"] = "approved"
            if c["column_name"] == "gia_von":
                c["tags"] = ["financial_sensitive"]
            else:
                c["tags"] = ["public_ops"]
        pol_put = client.put(f"/v1/workspaces/{ws_id}/rbac-policy", headers=owner_hdr, json=policy)
        assert pol_put.status_code == 200, pol_put.text
        assert "operator" in pol_put.json()["roles_materialized"]

        # 4. Owner adds a Branch-HN Staff member (operator, RLS chi_nhanh=['CN_HN'], ui_can_view_sql=False)
        add_m = client.post(
            f"/v1/workspaces/{ws_id}/members",
            headers=owner_hdr,
            json={
                "email": "hn.staff@example.vn",
                "display_name": "Nhân viên HN",
                "password": "StaffPassword123",
                "role_id": "operator",
                "row_filters": {"chi_nhanh": ["CN_HN"]},
                "ui_can_view_sql": False,
            },
        )
        assert add_m.status_code == 201, add_m.text

        # Staff logs in and receives JWT
        st_login = client.post(
            "/v1/auth/login",
            json={"email": "hn.staff@example.vn", "password": "StaffPassword123"},
        )
        assert st_login.status_code == 200
        staff_hdr = {"Authorization": f"Bearer {st_login.json()['access_token']}"}

        # Staff is FORBIDDEN from admin endpoints
        assert client.get(f"/v1/workspaces/{ws_id}/members", headers=staff_hdr).status_code == 403
        assert client.get(f"/v1/workspaces/{ws_id}/rbac-policy", headers=staff_hdr).status_code == 403
        assert client.get(f"/v1/workspaces/{ws_id}/jobs", headers=staff_hdr).status_code == 403

        # Staff table preview enforces BOTH TBAC (no `gia_von` column!) AND RLS (only CN_HN row!)
        prev = client.get(f"/v1/workspaces/{ws_id}/tables/ban_hang/preview", headers=staff_hdr)
        assert prev.status_code == 200, prev.text
        pdata = prev.json()
        assert "gia_von" not in pdata["columns"]
        assert pdata["total_rows"] == 1
        assert all("CN_HN" in r for r in pdata["rows"])

        # 5. Persistent Conversation History + Cross-User Isolation + SQL Redaction for Staff
        q_owner = client.post(
            f"/v1/workspaces/{ws_id}/query",
            headers=owner_hdr,
            json={"question": "Tổng doanh thu toàn hệ thống?", "as_of_date": "2026-01-31"},
        )
        assert q_owner.status_code == 200, q_owner.text
        o_resp = q_owner.json()["response"]
        assert o_resp["answer"] is not None, o_resp
        assert o_resp["answer"]["value"] == 900000
        owner_conv_id = o_resp["conversation_id"]

        q_staff = client.post(
            f"/v1/workspaces/{ws_id}/query",
            headers=staff_hdr,
            json={"question": "Doanh thu chi nhánh của tôi?", "as_of_date": "2026-01-31"},
        )
        assert q_staff.status_code == 200, q_staff.text
        s_resp = q_staff.json()["response"]
        assert s_resp["answer"] is not None, s_resp
        assert s_resp["answer"]["value"] == 500000  # RLS isolated!
        staff_conv_id = q_staff.json()["response"]["conversation_id"]

        # Owner lists ONLY owner's conversations; staff lists ONLY staff's
        o_convs = client.get(f"/v1/workspaces/{ws_id}/conversations", headers=owner_hdr).json()["conversations"]
        s_convs = client.get(f"/v1/workspaces/{ws_id}/conversations", headers=staff_hdr).json()["conversations"]
        assert [c["conversation_id"] for c in o_convs] == [owner_conv_id]
        assert [c["conversation_id"] for c in s_convs] == [staff_conv_id]

        # Staff CANNOT read owner's conversation turns
        assert client.get(f"/v1/conversations/{owner_conv_id}/turns", headers=staff_hdr).status_code == 403

        # Staff's own turns strip `verified_sql` because ui_can_view_sql=False
        s_turns = client.get(f"/v1/conversations/{staff_conv_id}/turns", headers=staff_hdr).json()["turns"]
        assert len(s_turns) == 1
        assert s_turns[0]["verified_sql"] is None

        # Owner CAN see verified_sql and delete own conversation
        o_turns = client.get(f"/v1/conversations/{owner_conv_id}/turns", headers=owner_hdr).json()["turns"]
        assert o_turns[0]["verified_sql"] is not None
        assert client.delete(f"/v1/conversations/{owner_conv_id}", headers=owner_hdr).status_code == 200
        assert client.get(f"/v1/workspaces/{ws_id}/conversations", headers=owner_hdr).json()["conversations"] == []

        # Logout revokes JWT immediately
        assert client.post("/v1/auth/logout", headers=owner_hdr).status_code == 200
        assert client.get("/v1/auth/me", headers=owner_hdr).status_code == 401
    finally:
        queue.shutdown(wait=True)


# --- Pillar 2: SQL Hard Timeout & Physical CROSS JOIN Guardrail ---


def test_sql_cross_join_guard_and_hard_timeout(tmp_path: Path) -> None:
    # Physical table CROSS JOIN must be rejected
    bad_cross = validate_readonly_duckdb_sql(
        "SELECT * FROM ban_hang CROSS JOIN khach_hang",
        allowed_tables={"ban_hang", "khach_hang"},
    )
    assert not bad_cross.valid
    assert any("CROSS" in e or "Cartesian" in e for e in bad_cross.errors)

    # Scalar CTE CROSS JOIN (standard % of total pattern) must still be ALLOWED
    good_cte_cross = validate_readonly_duckdb_sql(
        "WITH tot AS (SELECT SUM(doanh_thu) AS s FROM ban_hang) "
        "SELECT b.san_pham, b.doanh_thu * 100.0 / tot.s FROM ban_hang b CROSS JOIN tot",
        allowed_tables={"ban_hang"},
    )
    assert good_cte_cross.valid, good_cte_cross.errors

    # Hard query timeout via con.interrupt()
    import duckdb

    db_file = tmp_path / "timeout_test.duckdb"
    con = duckdb.connect(str(db_file))
    con.execute("CREATE TABLE t AS SELECT 1 AS x")
    con.close()

    heavy_sql = (
        "SELECT COUNT(*) FROM range(50000) a JOIN range(50000) b ON (a.range + b.range) % 999999 = -1"
    )
    res = execute_duckdb_readonly(db_file, heavy_sql, timeout_s=0.1)
    assert not res.ok
    assert res.error and "SQLTimeoutError" in res.error


# --- Pillar 3: Auto-Sync Connectors (Google Sheets, KiotViet, Sapo) ---


def test_google_sheets_and_vietnam_pos_connectors(tmp_path: Path) -> None:
    # URL parser test
    sid, gid = parse_google_sheet_url(
        "https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit#gid=12345"
    )
    assert sid == "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"
    assert gid == "12345"

    # Mock HTTP transports for Google Sheets, KiotViet, and Sapo
    def _gsheet_handler(request: httpx.Request) -> httpx.Response:
        if "private_sheet" in str(request.url):
            return httpx.Response(200, headers={"content-type": "text/html"}, text="<!doctype html><html>Sign in</html>")
        return httpx.Response(200, headers={"content-type": "text/csv"}, content=_sample_csv_bytes())

    def _kiotviet_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "connect/token" in url:
            return httpx.Response(200, json={"access_token": "kv_tok_123"})
        if "/invoices" in url:
            return httpx.Response(
                200,
                json={
                    "total": 1,
                    "data": [
                        {
                            "code": "HD0001",
                            "purchaseDate": "2026-02-10T09:00:00",
                            "branchName": "CN_HN",
                            "customerCode": "KH01",
                            "customerName": "Nguyễn Văn A",
                            "total": 350000,
                            "discount": 0,
                            "totalPayment": 350000,
                            "statusValue": "Hoàn thành",
                            "invoiceDetails": [
                                {
                                    "productCode": "SP01",
                                    "productName": "Cà phê muối",
                                    "quantity": 5,
                                    "price": 70000,
                                    "discount": 0,
                                    "subTotal": 350000,
                                }
                            ],
                        }
                    ],
                },
            )
        if "/products" in url:
            return httpx.Response(
                200,
                json={"total": 1, "data": [{"code": "SP01", "name": "Cà phê muối", "categoryName": "Đồ uống", "basePrice": 70000, "unit": "Ly"}]},
            )
        return httpx.Response(200, json={"total": 0, "data": []})

    def _sapo_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "orders": [
                    {
                        "code": "SON001",
                        "created_on": "2026-02-15T10:00:00Z",
                        "location_id": "HN",
                        "channel": "pos",
                        "total": 250000,
                        "total_discount": 10000,
                        "status": "finalized",
                        "payment_status": "paid",
                    }
                ]
            },
        )

    connectors = {
        "google_sheets": GoogleSheetsConnector(transport=httpx.MockTransport(_gsheet_handler)),
        "kiotviet": KiotVietConnector(transport=httpx.MockTransport(_kiotviet_handler)),
        "sapo": SapoConnector(transport=httpx.MockTransport(_sapo_handler)),
    }

    # Private HTML Google Sheet returns clean PermissionError
    with pytest.raises(PermissionError):
        connectors["google_sheets"].fetch(
            {
                "sheet_url": "https://docs.google.com/spreadsheets/d/private_sheet_123456789012345/edit",
                "export_format": "csv",
            }
        )

    app, _, _, queue, _ = _build_test_stack(tmp_path, connectors=connectors)
    try:
        client = TestClient(app)
        reg = client.post(
            "/v1/auth/register",
            json={
                "email": "conn.owner@example.vn",
                "password": "StrongPassword123",
                "display_name": "Chủ Shop",
                "workspace_name": "Sync Shop",
            },
        ).json()
        ws_id = reg["workspace"]["workspace_id"]
        hdr = {"Authorization": f"Bearer {reg['access_token']}"}

        # 1. Create & Sync Google Sheets Connector
        c_gs = client.post(
            f"/v1/workspaces/{ws_id}/connectors",
            headers=hdr,
            json={
                "name": "Báo cáo Google Sheet",
                "kind": "google_sheets",
                "config": {
                    "sheet_url": "https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit#gid=0",
                    "export_format": "csv",
                    "table_prefix": "gs_ban_hang",
                },
                "sync_interval_minutes": 60,
            },
        )
        assert c_gs.status_code == 201, c_gs.text
        gs_id = c_gs.json()["connector"]["connector_id"]

        sync_gs = client.post(f"/v1/workspaces/{ws_id}/connectors/{gs_id}/sync", headers=hdr)
        assert sync_gs.status_code == 202, sync_gs.text
        gs_job = sync_gs.json()["job_id"]
        for _ in range(50):
            st = client.get(f"/v1/workspaces/{ws_id}/jobs/{gs_job}", headers=hdr).json()["job"]["state"]
            if st in ("READY", "FAILED"):
                break
            time.sleep(0.05)
        assert st == "READY"

        # 2. Create KiotViet Connector -> verify secret masking -> Sync!
        c_kv = client.post(
            f"/v1/workspaces/{ws_id}/connectors",
            headers=hdr,
            json={
                "name": "KiotViet POS",
                "kind": "kiotviet",
                "config": {
                    "retailer": "cafepho",
                    "client_id": "cid_abc",
                    "client_secret": "super_secret_kv_9876",
                    "resources": ["invoices", "products"],
                },
            },
        )
        assert c_kv.status_code == 201, c_kv.text
        masked_cfg = c_kv.json()["connector"]["config"]
        assert "super_secret" not in str(masked_cfg)
        assert masked_cfg["client_secret"].endswith("9876")
        kv_id = c_kv.json()["connector"]["connector_id"]

        sync_kv = client.post(f"/v1/workspaces/{ws_id}/connectors/{kv_id}/sync", headers=hdr)
        assert sync_kv.status_code == 202
        kv_job = sync_kv.json()["job_id"]
        for _ in range(50):
            st = client.get(f"/v1/workspaces/{ws_id}/jobs/{kv_job}", headers=hdr).json()["job"]["state"]
            if st in ("READY", "FAILED"):
                break
            time.sleep(0.05)
        assert st == "READY"

        # Verify tables created from KiotViet sync
        ws_stat = client.get(f"/v1/workspaces/{ws_id}/status", headers=hdr).json()
        tnames = {t["table_name"] for t in ws_stat["tables"]}
        assert "hoa_don_kiotviet" in tnames
        assert "chi_tiet_hoa_don_kiotviet" in tnames
        assert "san_pham_kiotviet" in tnames

        # 3. Create & Sync Sapo Connector -> verify access_token masking
        c_sapo = client.post(
            f"/v1/workspaces/{ws_id}/connectors",
            headers=hdr,
            json={
                "name": "Sapo POS",
                "kind": "sapo",
                "config": {
                    "store_domain": "cafepho.mysapo.net",
                    "access_token": "sapo_secret_token_4321",
                },
            },
        )
        assert c_sapo.status_code == 201, c_sapo.text
        assert "sapo_secret" not in str(c_sapo.json()["connector"]["config"])
        sapo_id = c_sapo.json()["connector"]["connector_id"]
        sync_sapo = client.post(f"/v1/workspaces/{ws_id}/connectors/{sapo_id}/sync", headers=hdr)
        assert sync_sapo.status_code == 202
        sapo_job = sync_sapo.json()["job_id"]
        for _ in range(50):
            st = client.get(f"/v1/workspaces/{ws_id}/jobs/{sapo_job}", headers=hdr).json()["job"]["state"]
            if st in ("READY", "FAILED"):
                break
            time.sleep(0.05)
        assert st == "READY"
    finally:
        queue.shutdown(wait=True)


def test_compiled_react_spa_and_system_status_served(tmp_path: Path) -> None:
    app, _, _, queue, _ = _build_test_stack(tmp_path)
    try:
        client = TestClient(app)
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert '<div id="root"></div>' in root_resp.text
        assert "/assets/" in root_resp.text

        reg = client.post(
            "/v1/auth/register",
            json={
                "email": "ui.owner@example.vn",
                "password": "StrongPassword123",
                "display_name": "UI Owner",
            },
        ).json()
        hdr = {"Authorization": f"Bearer {reg['access_token']}"}
        sys_resp = client.get("/v1/system/status", headers=hdr)
        assert sys_resp.status_code == 200
        sdata = sys_resp.json()
        assert sdata["async_queue_enabled"] is True
        assert sdata["connectors_enabled"] is True
        assert sdata["auth_enabled"] is True
    finally:
        queue.shutdown(wait=True)
