"""E2E Tests for NL-Defined Monitors & Automatic Post-Ingest/Sync Watchdog Hook."""

from __future__ import annotations

import json
import time
from pathlib import Path

from fastapi.testclient import TestClient

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.core.config import DataMateConfig
from datamate.infra.auth.service import AuthService, CompositeUserResolver, JWTUserResolver
from datamate.infra.llm.client import ModelTurn
from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.security.audit import AuditLogStore
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.interfaces.api.app import create_app


class _MonitorCompilerStubClient:
    """Deterministic LLM stub that compiles NL monitor rules to DuckDB Check SQL."""

    model_id = "stub-compiler"

    def chat(self, messages, **kwargs):
        return ModelTurn(
            content=json.dumps(
                {
                    "feasible": True,
                    "suggested_name": "Cảnh báo đơn giá cao bất thường",
                    "check_sql": "SELECT ma_don, chi_nhanh, doanh_thu FROM don_hang WHERE doanh_thu > 1000000",
                    "reason": "Tìm các đơn hàng có doanh_thu vượt 1,000,000 VND.",
                },
                ensure_ascii=False,
            ),
            tool_calls=[],
        )


def test_nl_monitor_compile_and_post_ingest_auto_hook(tmp_path: Path) -> None:
    cfg = DataMateConfig(data_root=tmp_path / "dm_hook")
    pipeline = IngestPipeline(config=cfg)
    mem = AgentMemoryStore(cfg.data_root / "memory.sqlite")
    auth = AuthService(cfg.data_root / "auth.sqlite")
    audit = AuditLogStore(cfg.data_root / "audit.sqlite")
    queue = AsyncIngestQueue(pipeline, max_workers=2)
    agent = DataMateAgent(
        model_client=_MonitorCompilerStubClient(),
        memory_store=mem,
        config=AgentConfig(enable_query_cache=False, enable_evaluator_optimizer=False),
    )
    app = create_app(
        pipeline=pipeline,
        agent=agent,
        user_resolver=CompositeUserResolver([JWTUserResolver(auth, catalog_store=pipeline.catalog_store)]),
        auth_service=auth,
        ingest_queue=queue,
        audit_store=audit,
    )
    try:
        client = TestClient(app)
        reg = client.post(
            "/v1/auth/register",
            json={"email": "hook@shop.vn", "password": "Password123!", "display_name": "Hook Owner"},
        ).json()
        ws_id = reg["workspace"]["workspace_id"]
        hdr = {"Authorization": f"Bearer {reg['access_token']}"}

        # 1. Initial upload (normal data: NO order > 1,000,000 -> monitor should NOT trigger yet!)
        csv_v1 = (
            "ma_don,ngay,chi_nhanh,doanh_thu\n"
            "DH01,2026-01-05,CN_HN,500000\n"
            "DH02,2026-01-10,CN_HN,400000\n"
            "DH03,2026-02-05,CN_HN,200000\n"
            "DH04,2026-02-10,CN_HN,100000\n"
        ).encode("utf-8")
        r1 = client.post(
            f"/v1/workspaces/{ws_id}/ingest",
            headers=hdr,
            files=[("files", ("don_hang.csv", csv_v1, "text/csv"))],
            data={"ingest_mode": "full_replace", "async_mode": "false"},
        )
        assert r1.status_code == 200, r1.text

        # Post-ingest auto-hook MUST have already populated Watchdog insights without manual call!
        ins1 = client.get(f"/v1/workspaces/{ws_id}/insights", headers=hdr).json()["report"]
        assert ins1 is not None
        assert ins1["mode"] == "scan_only"
        assert ins1["signals_detected"] >= 1  # Jan 900k -> Feb 300k (-66.7% drop!)

        # 2. Compile & create NL Monitor ("Báo tôi nếu có đơn > 1 triệu")
        comp = client.post(
            f"/v1/workspaces/{ws_id}/monitors/compile",
            headers=hdr,
            json={"condition_nl": "Báo tôi nếu có đơn hàng nào doanh thu vượt 1 triệu"},
        )
        assert comp.status_code == 200, comp.text
        cdata = comp.json()
        assert cdata["feasible"] is True
        assert cdata["triggered"] is False
        assert cdata["match_count"] == 0

        created = client.post(
            f"/v1/workspaces/{ws_id}/monitors",
            headers=hdr,
            json={
                "name": cdata["suggested_name"],
                "condition_nl": "Báo tôi nếu có đơn hàng nào doanh thu vượt 1 triệu",
                "check_sql": cdata["check_sql"],
            },
        )
        assert created.status_code == 201, created.text
        mon_id = created.json()["monitor"]["monitor_id"]
        assert created.json()["monitor"]["last_triggered"] is False

        # 3. Upload NEW data via Async Ingest Queue containing a 2,500,000 order!
        #    The post-publish hook MUST automatically re-evaluate the monitor -> last_triggered=True!
        csv_v2 = (
            "ma_don,ngay,chi_nhanh,doanh_thu\n"
            "DH01,2026-01-05,CN_HN,500000\n"
            "DH02,2026-01-10,CN_HN,400000\n"
            "DH03,2026-02-05,CN_HN,200000\n"
            "DH04,2026-02-10,CN_HN,100000\n"
            "DH_SPIKE,2026-02-15,CN_HCM,2500000\n"
        ).encode("utf-8")
        up_async = client.post(
            f"/v1/workspaces/{ws_id}/ingest",
            headers=hdr,
            files=[("files", ("don_hang.csv", csv_v2, "text/csv"))],
            data={"ingest_mode": "full_replace", "async_mode": "true", "confirm_data_reduction": "true"},
        )
        assert up_async.status_code == 202
        job_id = up_async.json()["job_id"]
        for _ in range(60):
            st = client.get(f"/v1/workspaces/{ws_id}/jobs/{job_id}", headers=hdr).json()["job"]["state"]
            if st in ("READY", "FAILED"):
                break
            time.sleep(0.05)
        assert st == "READY"

        # Verify Monitor was AUTOMATICALLY triggered by post-publish hook (0 manual clicks!)
        mons = client.get(f"/v1/workspaces/{ws_id}/monitors", headers=hdr).json()["monitors"]
        target = next(m for m in mons if m["monitor_id"] == mon_id)
        assert target["last_triggered"] is True
        assert target["last_match_count"] == 1
        assert target["last_sample_rows"][0][0] == "DH_SPIKE"

        # Audit log recorded `auto_post_ingest_scan`
        aud = client.get(f"/v1/workspaces/{ws_id}/audit-logs?action=auto_post_ingest_scan", headers=hdr).json()["events"]
        assert len(aud) >= 2
    finally:
        queue.shutdown(wait=True)
