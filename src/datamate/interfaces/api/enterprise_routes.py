"""Enterprise Package A & B API Routes:
- Package A: Pin to Dashboard (0-LLM verified SQL execution), Knowledge/VQR + Drift Check, Direct SQL Re-run.
- Package B: Quarantine Inspector + UTF-8 BOM CSV Download, Approved Mart Builder, Audit Log Viewer.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import re
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Literal

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field

from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.agent.tools.sandbox import (
    create_ephemeral_rls_connection,
    execute_duckdb_readonly,
    readonly_duckdb_config,
)
from datamate.agent.watchdog.investigator import ProactiveWatchdogAgent, WatchdogStore
from datamate.agent.watchdog.monitors import (
    MonitorStore,
    WorkspaceMonitor,
    compile_nl_monitor,
    evaluate_single_monitor,
    evaluate_workspace_monitors,
)
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.security import Principal
from datamate.infra.memory.store import DashboardPin, TrustedAsset, WorkspaceProfile
from datamate.infra.security.audit import AuditLogStore
from datamate.infra.security.ratelimit import SlidingWindowRateLimiter
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import ApprovedMartSpec, WorkspaceRBACPolicy
from datamate.ingestion.reconcile import ReconciliationError

_MART_NAME_RE = re.compile(r"^mart_[a-z][a-z0-9_]{1,60}$")


class CreatePinRequest(BaseModel):
    title: str = Field(min_length=1, max_length=160)
    question: str = Field(default="", max_length=500)
    verified_sql: str = Field(min_length=5, max_length=8000)
    chart_type: Literal["kpi", "bar", "line", "table"] = "table"
    unit: str | None = Field(default=None, max_length=32)


class UpdateProfileRequest(BaseModel):
    business_rules: list[str] = Field(default_factory=list)
    default_ranking_metric: str = Field(default="quantity_base_unit")
    exclude_cancelled_orders: bool = True
    exclude_returned_orders: bool = True
    timezone: str = "Asia/Ho_Chi_Minh"


class CreateVqrRequest(BaseModel):
    question_pattern: str = Field(min_length=2, max_length=500)
    verified_sql: str = Field(min_length=5, max_length=8000)
    domain: str = Field(default="general", max_length=64)
    required_tags: list[str] = Field(default_factory=lambda: ["public_ops"])


class DirectSQLRequest(BaseModel):
    sql: str = Field(min_length=5, max_length=8000)
    max_rows: int = Field(default=100, ge=1, le=500)


class CreateMartRequest(BaseModel):
    mart_name: str = Field(min_length=6, max_length=64)
    sql: str = Field(min_length=10, max_length=8000)
    source_columns: list[tuple[str, str]] = Field(default_factory=list)
    description: str = Field(default="", max_length=500)


class RunWatchdogRequest(BaseModel):
    mode: Literal["scan_only", "deep_investigate"] = "scan_only"
    max_signals: int = Field(default=6, ge=1, le=12)
    max_investigations: int = Field(default=2, ge=1, le=4)
    as_of_date: str | None = None


class CompileMonitorRequest(BaseModel):
    condition_nl: str = Field(min_length=4, max_length=1000)
    as_of_date: str | None = None


class CreateMonitorRequest(BaseModel):
    name: str = Field(min_length=1, max_length=160)
    condition_nl: str = Field(min_length=4, max_length=1000)
    check_sql: str | None = Field(default=None, max_length=8000)
    auto_investigate: bool = False


class RunMonitorRequest(BaseModel):
    investigate: bool = False
    as_of_date: str | None = None


def _resolve_principal_db_path(
    pipeline: IngestPipeline,
    workspace_id: str,
    principal: Principal,
) -> tuple[SnapshotManifest, Path]:
    snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
    if snap is None:
        raise HTTPException(status_code=404, detail="Workspace chưa có dữ liệu.")
    manifest = SnapshotManifest.model_validate(snap["manifest"])
    if manifest.role_duckdb_keys and principal.role_id in manifest.role_duckdb_keys:
        db_key = manifest.role_duckdb_keys[principal.role_id]
    elif principal.is_owner:
        db_key = manifest.gold_duckdb_key
    else:
        raise HTTPException(
            status_code=403,
            detail=f"Role '{principal.role_id}' chưa có database RBAC trong snapshot hiện tại.",
        )
    return manifest, pipeline.object_store.resolve_path(db_key)


def _list_allowed_tables(db_path: Path) -> set[str]:
    con = duckdb.connect(str(db_path), read_only=True, config=readonly_duckdb_config())
    try:
        return {
            str(r[0]).lower()
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
    finally:
        con.close()


def _execute_verified_sql_for_principal(
    *,
    db_path: Path,
    sql: str,
    principal: Principal,
    max_rows: int = 100,
    timeout_s: float = 8.0,
    allowed_tables: set[str] | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    eff_allowed = allowed_tables if allowed_tables is not None else _list_allowed_tables(db_path)
    check = validate_readonly_duckdb_sql(sql, allowed_tables=eff_allowed)
    if not check.valid:
        err_msg = "; ".join(check.errors)
        is_rbac = "Unknown or unauthorized table" in err_msg
        return {
            "ok": False,
            "blocked_by_rbac": is_rbac,
            "error": err_msg,
            "columns": [],
            "rows": [],
            "total_rows": 0,
            "tables_used": check.tables_used,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }
    norm_sql = check.normalized_sql or sql
    res = execute_duckdb_readonly(
        db_path,
        norm_sql,
        max_rows_return=max_rows,
        timeout_s=timeout_s,
        row_filters=(principal.row_filters or None),
        connection=connection,
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    if not res.ok:
        err = res.error or "SQL execution error"
        is_rbac = (not principal.is_owner) and (
            "Binder Error" in err or "not found in FROM clause" in err or "does not have a column" in err
        )
        return {
            "ok": False,
            "blocked_by_rbac": is_rbac,
            "error": err,
            "columns": [],
            "rows": [],
            "total_rows": 0,
            "tables_used": check.tables_used,
            "elapsed_ms": elapsed_ms,
        }
    return {
        "ok": True,
        "blocked_by_rbac": False,
        "error": None,
        "columns": res.columns,
        "rows": res.rows,
        "total_rows": res.total_rows,
        "truncated": res.truncated,
        "tables_used": check.tables_used,
        "elapsed_ms": elapsed_ms,
    }


def register_enterprise_routes(
    app: FastAPI,
    *,
    pipeline: IngestPipeline,
    agent: DataMateAgent,
    audit_store: AuditLogStore,
    rate_limiter: SlidingWindowRateLimiter,
    ingest_queue: AsyncIngestQueue,
    get_principal: Callable[..., Principal],
    assert_workspace_access: Callable[[Principal, str], None],
    assert_owner: Callable[[Principal, str], None],
    sql_rate_limit_per_min: int = 120,
) -> None:
    """Attach Package A (Dashboard, Knowledge/VQR, Direct SQL) & Package B (Quarantine, Marts, Audit) routes."""

    # =========================================================================
    # PACKAGE A1: PIN TO DASHBOARD (Zero-LLM, <100ms, RBAC & RLS Isolated)
    # =========================================================================

    @app.get("/v1/workspaces/{workspace_id}/dashboard/pins")
    async def list_dashboard_pins_endpoint(
        workspace_id: str,
        execute: bool = False,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        if agent.memory_store is None:
            return {"pins": []}
        pins = agent.memory_store.list_dashboard_pins(workspace_id)
        if not execute or not pins:
            return {
                "pins": [
                    {
                        "pin": {
                            **p.model_dump(),
                            "verified_sql": p.verified_sql if principal.ui_can_view_sql else None,
                        },
                        "result": None,
                    }
                    for p in pins
                ]
            }

        manifest, db_path = _resolve_principal_db_path(pipeline, workspace_id, principal)

        def _run_all() -> list[dict[str, Any]]:
            # Materialize RLS / open read-only DuckDB ONCE for the entire Dashboard batch
            # (skip _dm_entity_index materialization because 0-LLM dashboard cards never query it).
            if principal.row_filters:
                con = create_ephemeral_rls_connection(
                    db_path,
                    row_filters=principal.row_filters,
                    include_entity_index=False,
                )
            else:
                con = duckdb.connect(str(db_path), read_only=True, config=readonly_duckdb_config())
            try:
                allowed = {
                    str(r[0]).lower()
                    for r in con.execute(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
                    ).fetchall()
                }
                items: list[dict[str, Any]] = []
                for p in pins:
                    r = _execute_verified_sql_for_principal(
                        db_path=db_path,
                        sql=p.verified_sql,
                        principal=principal,
                        max_rows=50,
                        timeout_s=8.0,
                        allowed_tables=allowed,
                        connection=con,
                    )
                    items.append(
                        {
                            "pin": {
                                **p.model_dump(),
                                "verified_sql": p.verified_sql if principal.ui_can_view_sql else None,
                            },
                            "result": r,
                        }
                    )
                return items
            finally:
                con.close()

        executed = await asyncio.to_thread(_run_all)
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="dashboard_refresh",
            status="ok",
            summary=f"Refreshed {len(executed)} pinned cards on {manifest.snapshot_id}",
        )
        return {"active_snapshot_id": manifest.snapshot_id, "pins": executed}

    @app.post("/v1/workspaces/{workspace_id}/dashboard/pins", status_code=201)
    def create_dashboard_pin_endpoint(
        workspace_id: str,
        body: CreatePinRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        if not (principal.is_owner or principal.ui_can_view_sql):
            raise HTTPException(status_code=403, detail="Chỉ Owner hoặc Analyst có quyền SQL mới được ghim thẻ Dashboard.")
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        _, db_path = _resolve_principal_db_path(pipeline, workspace_id, principal)
        allowed = _list_allowed_tables(db_path)
        check = validate_readonly_duckdb_sql(body.verified_sql, allowed_tables=allowed)
        if not check.valid:
            raise HTTPException(status_code=422, detail="; ".join(check.errors))
        pin = DashboardPin(
            workspace_id=workspace_id,
            created_by=principal.user_id,
            title=body.title.strip(),
            question=body.question.strip(),
            verified_sql=check.normalized_sql or body.verified_sql.strip(),
            chart_type=body.chart_type,
            unit=body.unit,
        )
        saved = agent.memory_store.save_dashboard_pin(pin)
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="dashboard_pin_create",
            status="ok",
            summary=f"Pinned '{saved.title}'",
            tables_used=check.tables_used,
        )
        return {"pin": saved.model_dump()}

    @app.delete("/v1/workspaces/{workspace_id}/dashboard/pins/{pin_id}")
    def delete_dashboard_pin_endpoint(
        workspace_id: str,
        pin_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        pin = agent.memory_store.get_dashboard_pin(workspace_id, pin_id)
        if pin is None:
            raise HTTPException(status_code=404, detail="Dashboard pin not found.")
        if not principal.is_owner and pin.created_by != principal.user_id:
            raise HTTPException(status_code=403, detail="Không có quyền xóa thẻ Dashboard này.")
        agent.memory_store.delete_dashboard_pin(workspace_id, pin_id)
        return {"deleted": True, "pin_id": pin_id}

    # =========================================================================
    # PACKAGE A2: KNOWLEDGE / SEMANTIC RULES & VQR + DRIFT AUTO-CHECK
    # =========================================================================

    @app.get("/v1/workspaces/{workspace_id}/knowledge/profile")
    def get_knowledge_profile(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        if agent.memory_store is None:
            return {"profile": WorkspaceProfile(workspace_id=workspace_id).model_dump()}
        prof = agent.memory_store.get_profile(workspace_id) or WorkspaceProfile(workspace_id=workspace_id)
        return {"profile": prof.model_dump()}

    @app.put("/v1/workspaces/{workspace_id}/knowledge/profile")
    def put_knowledge_profile(
        workspace_id: str,
        body: UpdateProfileRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "chỉnh sửa quy tắc nghiệp vụ")
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
        schema_hash = str(snap["schema_hash"]) if snap else None
        existing = agent.memory_store.get_profile(workspace_id)
        next_ver = (existing.contract_version + 1) if existing else 1
        prof = WorkspaceProfile(
            workspace_id=workspace_id,
            profile_version=f"wp-v{next_ver}",
            contract_version=next_ver,
            schema_hash=schema_hash,
            status="approved",
            business_rules=[r.strip() for r in body.business_rules if r.strip()],
            default_ranking_metric=body.default_ranking_metric,
            exclude_cancelled_orders=body.exclude_cancelled_orders,
            exclude_returned_orders=body.exclude_returned_orders,
            timezone=body.timezone,
        )
        agent.memory_store.save_profile(prof)
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="knowledge_profile_update",
            status="ok",
            summary=f"Updated {len(prof.business_rules)} business rules (v{next_ver})",
        )
        return {"profile": prof.model_dump()}

    @app.get("/v1/workspaces/{workspace_id}/knowledge/vqr")
    def list_vqr_assets(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "quản lý kho câu hỏi chuẩn (VQR)")
        if agent.memory_store is None:
            return {"assets": []}
        assets = agent.memory_store.list_all_trusted_assets(workspace_id)
        return {"assets": [a.model_dump() for a in assets]}

    @app.post("/v1/workspaces/{workspace_id}/knowledge/vqr", status_code=201)
    def create_vqr_asset(
        workspace_id: str,
        body: CreateVqrRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "thêm câu hỏi chuẩn (VQR)")
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        manifest, db_path = _resolve_principal_db_path(pipeline, workspace_id, principal)
        allowed = _list_allowed_tables(db_path)
        check = validate_readonly_duckdb_sql(body.verified_sql, allowed_tables=allowed)
        if not check.valid:
            raise HTTPException(status_code=422, detail="; ".join(check.errors))
        asset = TrustedAsset(
            asset_id=f"vqr_{uuid.uuid4().hex[:10]}",
            workspace_id=workspace_id,
            schema_hash=manifest.schema_hash,
            domain=body.domain.strip() or "general",
            question_pattern=body.question_pattern.strip(),
            verified_sql=check.normalized_sql or body.verified_sql.strip(),
            verified_by=f"owner:{principal.user_id}",
            needs_reverification=False,
            required_tags=body.required_tags or ["owner_only"],
            rbac_policy_version=manifest.rbac_policy_version or principal.rbac_policy_version,
        )
        agent.memory_store.save_trusted_asset(asset)
        return {"asset": asset.model_dump()}

    @app.delete("/v1/workspaces/{workspace_id}/knowledge/vqr/{asset_id}")
    def delete_vqr_asset(
        workspace_id: str,
        asset_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xóa câu hỏi chuẩn (VQR)")
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        if not agent.memory_store.delete_trusted_asset(workspace_id, asset_id):
            raise HTTPException(status_code=404, detail="VQR asset not found.")
        return {"deleted": True, "asset_id": asset_id}

    @app.post("/v1/workspaces/{workspace_id}/knowledge/vqr/check-drift")
    async def check_vqr_drift_endpoint(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "kiểm tra drift VQR")
        if agent.memory_store is None:
            return {"checked": 0, "passed": 0, "broken": 0, "results": []}
        manifest, db_path = _resolve_principal_db_path(pipeline, workspace_id, principal)
        assets = agent.memory_store.list_all_trusted_assets(workspace_id)

        def _check_all() -> list[dict[str, Any]]:
            out: list[dict[str, Any]] = []
            for a in assets:
                r = _execute_verified_sql_for_principal(
                    db_path=db_path,
                    sql=a.verified_sql,
                    principal=principal,
                    max_rows=5,
                    timeout_s=5.0,
                )
                if r["ok"]:
                    agent.memory_store.set_trusted_asset_status(
                        workspace_id=workspace_id,
                        asset_id=a.asset_id,
                        needs_reverification=False,
                        schema_hash=manifest.schema_hash,
                    )
                    out.append({"asset_id": a.asset_id, "question_pattern": a.question_pattern, "status": "ok", "error": None})
                else:
                    agent.memory_store.set_trusted_asset_status(
                        workspace_id=workspace_id,
                        asset_id=a.asset_id,
                        needs_reverification=True,
                    )
                    out.append({"asset_id": a.asset_id, "question_pattern": a.question_pattern, "status": "broken", "error": r["error"]})
            return out

        results = await asyncio.to_thread(_check_all)
        passed = sum(1 for x in results if x["status"] == "ok")
        broken = len(results) - passed
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="vqr_drift_check",
            status="ok" if broken == 0 else "error",
            summary=f"Checked {len(results)} VQR queries: {passed} ok, {broken} broken",
        )
        return {
            "active_snapshot_id": manifest.snapshot_id,
            "schema_hash": manifest.schema_hash,
            "checked": len(results),
            "passed": passed,
            "broken": broken,
            "results": results,
        }

    # =========================================================================
    # PACKAGE A3: DIRECT READ-ONLY SQL RE-RUN (DataLine-style Inline SQL Runner)
    # =========================================================================

    @app.post("/v1/workspaces/{workspace_id}/sql/execute")
    async def execute_direct_sql_endpoint(
        workspace_id: str,
        body: DirectSQLRequest,
        request: Request,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        if not principal.ui_can_view_sql:
            audit_store.record(
                workspace_id=workspace_id,
                user_id=principal.user_id,
                role_id=principal.role_id,
                action="sql_execute",
                status="denied",
                summary="Caller lacks ui_can_view_sql permission",
            )
            raise HTTPException(status_code=403, detail="Tài khoản không có quyền thực thi SQL trực tiếp.")

        allowed_rl, retry_after = rate_limiter.check(
            f"sql:{principal.workspace_id}:{principal.user_id}",
            limit=sql_rate_limit_per_min,
            window_seconds=60.0,
        )
        if not allowed_rl:
            raise HTTPException(
                status_code=429,
                detail="Quá giới hạn tần suất chạy SQL. Vui lòng thử lại sau.",
                headers={"Retry-After": str(retry_after)},
            )

        _, db_path = _resolve_principal_db_path(pipeline, workspace_id, principal)
        res = await asyncio.to_thread(
            _execute_verified_sql_for_principal,
            db_path=db_path,
            sql=body.sql,
            principal=principal,
            max_rows=body.max_rows,
            timeout_s=8.0,
        )
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="sql_execute",
            status="ok" if res["ok"] else ("denied" if res.get("blocked_by_rbac") else "error"),
            summary=" ".join(body.sql.split())[:200],
            tables_used=res.get("tables_used") or [],
        )
        if not res["ok"]:
            status_code = 403 if res.get("blocked_by_rbac") else 422
            raise HTTPException(status_code=status_code, detail=res["error"])
        return res

    # =========================================================================
    # PACKAGE B1: QUARANTINE INSPECTOR & EXCEL-READY CSV DOWNLOAD
    # =========================================================================

    @app.get("/v1/workspaces/{workspace_id}/quarantine")
    def inspect_quarantine_endpoint(
        workspace_id: str,
        limit: int = 50,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xem dữ liệu lỗi (Quarantine)")
        snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
        if snap is None:
            return {"active_snapshot_id": None, "total_quarantined_rows": 0, "tables": []}
        manifest = SnapshotManifest.model_validate(snap["manifest"])
        safe_limit = max(1, min(200, int(limit)))
        tables_out: list[dict[str, Any]] = []
        total_q = 0
        for st in manifest.silver_tables:
            q_cnt = int(st.row_conservation.quarantined_rows)
            if not st.quarantine_object_key or q_cnt <= 0:
                continue
            if not pipeline.object_store.exists(st.quarantine_object_key):
                continue
            q_path = pipeline.object_store.resolve_path(st.quarantine_object_key)
            con = duckdb.connect(":memory:")
            try:
                esc = str(q_path).replace("'", "''")
                cur = con.execute(f"SELECT * FROM read_parquet('{esc}') LIMIT {safe_limit}")
                cols = [d[0] for d in (cur.description or [])]
                rows = [[None if v is None else str(v) for v in r] for r in cur.fetchall()]
                actual_cnt = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{esc}')").fetchone()[0])
            finally:
                con.close()
            total_q += actual_cnt
            tables_out.append(
                {
                    "table_name": st.table_name,
                    "quarantined_rows": actual_cnt,
                    "columns": cols,
                    "sample_rows": rows,
                }
            )
        return {
            "active_snapshot_id": manifest.snapshot_id,
            "total_quarantined_rows": total_q,
            "tables": tables_out,
        }

    @app.get("/v1/workspaces/{workspace_id}/quarantine/{table_name}/download")
    def download_quarantine_csv(
        workspace_id: str,
        table_name: str,
        principal: Principal = Depends(get_principal),
    ) -> Response:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "tải dữ liệu lỗi (Quarantine)")
        snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
        if snap is None:
            raise HTTPException(status_code=404, detail="Workspace chưa có dữ liệu.")
        manifest = SnapshotManifest.model_validate(snap["manifest"])
        target = next((t for t in manifest.silver_tables if t.table_name == table_name), None)
        if target is None or not target.quarantine_object_key or not pipeline.object_store.exists(target.quarantine_object_key):
            raise HTTPException(status_code=404, detail=f"Không có dữ liệu quarantine cho bảng '{table_name}'.")
        q_path = pipeline.object_store.resolve_path(target.quarantine_object_key)
        con = duckdb.connect(":memory:")
        try:
            esc = str(q_path).replace("'", "''")
            cur = con.execute(f"SELECT * FROM read_parquet('{esc}')")
            cols = [d[0] for d in (cur.description or [])]
            rows = cur.fetchall()
        finally:
            con.close()
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(cols)
        for r in rows:
            writer.writerow(["" if v is None else str(v) for v in r])
        csv_bytes = ("\ufeff" + buf.getvalue()).encode("utf-8")
        safe_fn = re.sub(r"[^A-Za-z0-9_-]", "_", table_name)
        return Response(
            content=csv_bytes,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="quarantine_{safe_fn}.csv"'},
        )

    # =========================================================================
    # PACKAGE B2: APPROVED MART BUILDER (Gold Modeling + Automatic Taint Inheritance)
    # =========================================================================

    @app.get("/v1/workspaces/{workspace_id}/marts")
    def list_approved_marts(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "quản lý Approved Marts")
        state = pipeline.get_workspace_rbac_state(workspace_id)
        policy = WorkspaceRBACPolicy.model_validate(state["policy"])
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": state["active_snapshot_id"],
            "marts": [m.model_dump() for m in policy.approved_marts],
            "available_columns": [
                {"table_name": c.table_name, "column_name": c.column_name, "tags": c.tags, "review_status": c.review_status}
                for c in policy.classifications
            ],
        }

    @app.post("/v1/workspaces/{workspace_id}/marts", status_code=201)
    async def create_or_update_mart(
        workspace_id: str,
        body: CreateMartRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "tạo Approved Mart")
        mname = body.mart_name.strip().lower()
        if not _MART_NAME_RE.match(mname):
            raise HTTPException(
                status_code=400,
                detail="Tên mart phải bắt đầu bằng 'mart_' và chỉ gồm chữ thường, số, gạch dưới (vd: mart_don_hang_hop_le).",
            )
        _, owner_db = _resolve_principal_db_path(pipeline, workspace_id, principal)
        allowed = _list_allowed_tables(owner_db)
        check = validate_readonly_duckdb_sql(body.sql, allowed_tables=allowed)
        if not check.valid:
            raise HTTPException(status_code=422, detail="; ".join(check.errors))
        norm_sql = check.normalized_sql or body.sql.strip()

        # Dry-run mart SQL on Owner Gold DB before persisting & rebuilding role DBs
        dry = await asyncio.to_thread(
            execute_duckdb_readonly,
            owner_db,
            f"SELECT * FROM ({norm_sql}) AS _mart_preview LIMIT 5",
            max_rows_return=5,
            timeout_s=8.0,
        )
        if not dry.ok:
            raise HTTPException(status_code=422, detail=f"SQL của Mart lỗi khi chạy thử: {dry.error}")

        state = pipeline.get_workspace_rbac_state(workspace_id)
        policy = WorkspaceRBACPolicy.model_validate(state["policy"])
        new_mart = ApprovedMartSpec(
            mart_name=mname,
            sql=norm_sql,
            source_columns=list(body.source_columns),
            description=body.description.strip(),
        )
        kept = [m for m in policy.approved_marts if m.mart_name.lower() != mname]
        kept.append(new_mart)
        updated_policy = policy.model_copy(update={"approved_marts": kept})

        try:
            apply_res = await asyncio.to_thread(
                pipeline.apply_rbac_policy,
                workspace_id=workspace_id,
                policy=updated_policy,
            )
        except (ReconciliationError, Exception) as exc:
            raise HTTPException(status_code=422, detail=f"Không thể vật liệu hóa Mart: {exc}") from exc

        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="mart_save",
            status="ok",
            summary=f"Materialized {mname} (source_cols={len(new_mart.source_columns)})",
            tables_used=check.tables_used,
        )
        return {
            "mart": new_mart.model_dump(),
            "preview_columns": dry.columns,
            "preview_rows": dry.rows,
            **apply_res,
        }

    @app.delete("/v1/workspaces/{workspace_id}/marts/{mart_name}")
    async def delete_mart_endpoint(
        workspace_id: str,
        mart_name: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xóa Approved Mart")
        state = pipeline.get_workspace_rbac_state(workspace_id)
        policy = WorkspaceRBACPolicy.model_validate(state["policy"])
        before = len(policy.approved_marts)
        kept = [m for m in policy.approved_marts if m.mart_name.lower() != mart_name.lower()]
        if len(kept) == before:
            raise HTTPException(status_code=404, detail=f"Mart '{mart_name}' không tồn tại.")
        updated_policy = policy.model_copy(update={"approved_marts": kept})
        apply_res = await asyncio.to_thread(
            pipeline.apply_rbac_policy,
            workspace_id=workspace_id,
            policy=updated_policy,
        )
        return {"deleted": True, "mart_name": mart_name, **apply_res}

    # =========================================================================
    # PACKAGE B3: AUDIT LOG VIEWER (Owner-Only)
    # =========================================================================

    @app.get("/v1/workspaces/{workspace_id}/audit-logs")
    def list_audit_logs_endpoint(
        workspace_id: str,
        limit: int = 100,
        action: str | None = None,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xem nhật ký kiểm toán (Audit Log)")
        events = audit_store.list_events(
            workspace_id=workspace_id,
            limit=max(1, min(300, int(limit))),
            action=(action.strip() if action and action.strip() else None),
        )
        return {"events": [e.model_dump() for e in events]}

    # =========================================================================
    # PROACTIVE WATCHDOG & NL-DEFINED MONITORS + AUTO-HOOK AFTER INGEST/SYNC
    # =========================================================================

    watchdog_store = WatchdogStore(pipeline.config.data_root / "watchdog.sqlite")
    watchdog_agent = ProactiveWatchdogAgent(agent=agent, store=watchdog_store)
    monitor_store = MonitorStore(pipeline.config.data_root / "monitors.sqlite")

    def _investigate_triggered_monitor(
        mon: WorkspaceMonitor,
        cols: list[str],
        rows: list[list[Any]],
        *,
        principal: Principal,
        as_of_date: str | None = None,
    ) -> str | None:
        preview = json.dumps({"columns": cols, "rows": rows[:10]}, ensure_ascii=False, default=str)
        q = (
            f"Quy tắc theo dõi '{mon.name}' ({mon.condition_nl}) vừa bị kích hoạt với {len(rows)}+ dòng vi phạm:\n"
            f"{preview}\n"
            f"Hãy điều tra nguyên nhân gốc rễ chính xác từ dữ liệu: so sánh các dòng vi phạm với mức bình quân nền "
            f"(LOẠI các dòng vi phạm ra khỏi tập baseline để tránh ô nhiễm trung bình), tách rõ nguyên nhân đến từ "
            f"đơn giá bán, đơn giá vốn, sản lượng, tỷ lệ trả/hủy hay cơ cấu sản phẩm/chi nhánh, và đề xuất 2 hành động xử lý ưu tiên."
        )
        eff_date = as_of_date
        if not eff_date:
            snap = pipeline.catalog_store.get_active_snapshot(principal.workspace_id)
            if snap:
                man = SnapshotManifest.model_validate(snap["manifest"])
                md = [t.date_coverage_max for t in man.silver_tables if t.date_coverage_max]
                eff_date = max(md)[:10] if md else None
        resp, _ = agent.answer_for_workspace(
            principal=principal,
            question=q,
            as_of_date=eff_date or "2026-12-31",
            catalog_store=pipeline.catalog_store,
            object_store=pipeline.object_store,
        )
        if resp.analysis and resp.analysis.executive_summary:
            parts = [resp.analysis.executive_summary]
            for f in (resp.analysis.findings or [])[:3]:
                if f.detail:
                    parts.append(f"- {f.title}: {f.detail}")
            return "\n".join(parts)
        if resp.answer and (resp.answer.formatted or resp.answer.value is not None):
            return str(resp.answer.formatted or resp.answer.value)
        if resp.abstain_reason:
            return f"[{resp.status.value}] {resp.abstain_reason}"
        return None

    def _post_publish_auto_scan(workspace_id: str, snapshot_id: str) -> None:
        """Auto-hook invoked after EVERY Upload / Google Sheets / KiotViet / Sapo publish (<200ms, 0 LLM)."""
        snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
        if snap is None:
            return
        man = SnapshotManifest.model_validate(snap["manifest"])
        owner_p = Principal(
            user_id="system_watchdog",
            workspace_id=workspace_id,
            role_id="owner",
            is_owner=True,
            allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
            rbac_policy_version=man.rbac_policy_version or "rbac-v0",
            ui_can_view_sql=True,
        )
        # 1. Stage-1 universal statistical scan (0 LLM, ~100ms)
        rep = watchdog_agent.run(
            principal=owner_p,
            catalog_store=pipeline.catalog_store,
            object_store=pipeline.object_store,
            mode="scan_only",
            max_signals=6,
        )
        # 2. Evaluate all user-defined NL Monitors (0 LLM unless auto_investigate=True & triggered)
        owner_db = pipeline.object_store.resolve_path(man.gold_duckdb_key)
        mon_results = evaluate_workspace_monitors(
            workspace_id=workspace_id,
            store=monitor_store,
            db_path=owner_db,
            snapshot_id=snapshot_id,
            investigate_fn=lambda m, c, r: _investigate_triggered_monitor(m, c, r, principal=owner_p),
        )
        triggered_cnt = sum(1 for m in mon_results if m.last_triggered)
        audit_store.record(
            workspace_id=workspace_id,
            user_id="system_watchdog",
            role_id="owner",
            action="auto_post_ingest_scan",
            status="ok",
            summary=(
                f"snapshot={snapshot_id} | signals={rep.signals_detected} ({rep.scan_ms}ms) | "
                f"monitors={len(mon_results)} (triggered={triggered_cnt})"
            ),
        )

    ingest_queue.add_post_publish_hook(_post_publish_auto_scan)

    @app.get("/v1/workspaces/{workspace_id}/insights")
    def get_latest_insights_endpoint(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        rep = watchdog_store.get_latest_run(
            workspace_id=workspace_id,
            role_id=principal.role_id,
            row_filters=principal.row_filters,
        )
        if rep is None:
            return {"report": None}
        # Strip SQL fields if caller no longer has ui_can_view_sql
        dumped = rep.model_dump()
        if not principal.ui_can_view_sql:
            for ins in dumped.get("insights") or []:
                ins["verified_sql"] = None
                ins["investigation_sql"] = None
        return {"report": dumped}

    @app.post("/v1/workspaces/{workspace_id}/insights/run")
    async def run_watchdog_insights_endpoint(
        workspace_id: str,
        body: RunWatchdogRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        try:
            rep = await asyncio.to_thread(
                watchdog_agent.run,
                principal=principal,
                catalog_store=pipeline.catalog_store,
                object_store=pipeline.object_store,
                mode=body.mode,
                max_signals=body.max_signals,
                max_investigations=body.max_investigations,
                as_of_date=body.as_of_date,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="watchdog_run",
            status="ok",
            summary=f"mode={body.mode}, signals={rep.signals_detected}, investigated={rep.signals_investigated} ({rep.total_ms}ms)",
        )
        return {"report": rep.model_dump()}

    # --- NL-Defined Custom Monitors (Compile-Once -> 0-LLM Auto-Check on Every Sync) ---

    @app.get("/v1/workspaces/{workspace_id}/monitors")
    def list_monitors_endpoint(
        workspace_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xem quy tắc theo dõi (Monitors)")
        return {"monitors": [m.model_dump() for m in monitor_store.list_monitors(workspace_id)]}

    @app.post("/v1/workspaces/{workspace_id}/monitors/compile")
    async def compile_monitor_endpoint(
        workspace_id: str,
        body: CompileMonitorRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "biên dịch quy tắc theo dõi")
        _, owner_db = _resolve_principal_db_path(pipeline, workspace_id, principal)
        try:
            res = await asyncio.to_thread(
                compile_nl_monitor,
                condition_nl=body.condition_nl,
                db_path=owner_db,
                model_client=agent.model,
                as_of_date=body.as_of_date,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail=f"LLM provider tạm thời không khả dụng khi biên dịch quy tắc ({type(exc).__name__}). Vui lòng thử lại sau.",
            ) from exc
        return res

    @app.post("/v1/workspaces/{workspace_id}/monitors", status_code=201)
    async def create_monitor_endpoint(
        workspace_id: str,
        body: CreateMonitorRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "tạo quy tắc theo dõi")
        manifest, owner_db = _resolve_principal_db_path(pipeline, workspace_id, principal)

        check_sql = (body.check_sql or "").strip()
        if not check_sql:
            try:
                compiled = await asyncio.to_thread(
                    compile_nl_monitor,
                    condition_nl=body.condition_nl,
                    db_path=owner_db,
                    model_client=agent.model,
                )
                check_sql = compiled["check_sql"]
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        else:
            allowed = _list_allowed_tables(owner_db)
            chk = validate_readonly_duckdb_sql(check_sql, allowed_tables=allowed)
            if not chk.valid:
                raise HTTPException(status_code=422, detail="; ".join(chk.errors))
            check_sql = chk.normalized_sql or check_sql

        mon = WorkspaceMonitor(
            workspace_id=workspace_id,
            created_by=principal.user_id,
            name=body.name.strip(),
            condition_nl=body.condition_nl.strip(),
            check_sql=check_sql,
            auto_investigate=body.auto_investigate,
        )
        evaluated = await asyncio.to_thread(
            evaluate_single_monitor,
            monitor=mon,
            store=monitor_store,
            db_path=owner_db,
            snapshot_id=manifest.snapshot_id,
            investigate_fn=(
                (lambda m, c, r: _investigate_triggered_monitor(m, c, r, principal=principal))
                if body.auto_investigate
                else None
            ),
        )
        audit_store.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="monitor_create",
            status="ok",
            summary=f"Created monitor '{evaluated.name}' (triggered={evaluated.last_triggered}, matches={evaluated.last_match_count})",
        )
        return {"monitor": evaluated.model_dump()}

    @app.post("/v1/workspaces/{workspace_id}/monitors/{monitor_id}/run")
    async def run_monitor_endpoint(
        workspace_id: str,
        monitor_id: str,
        body: RunMonitorRequest,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "chạy quy tắc theo dõi")
        mon = monitor_store.get_monitor(workspace_id, monitor_id)
        if mon is None:
            raise HTTPException(status_code=404, detail="Monitor not found.")
        manifest, owner_db = _resolve_principal_db_path(pipeline, workspace_id, principal)
        evaluated = await asyncio.to_thread(
            evaluate_single_monitor,
            monitor=mon,
            store=monitor_store,
            db_path=owner_db,
            snapshot_id=manifest.snapshot_id,
            investigate_fn=(
                (lambda m, c, r: _investigate_triggered_monitor(m, c, r, principal=principal, as_of_date=body.as_of_date))
                if body.investigate
                else None
            ),
        )
        return {"monitor": evaluated.model_dump()}

    @app.delete("/v1/workspaces/{workspace_id}/monitors/{monitor_id}")
    def delete_monitor_endpoint(
        workspace_id: str,
        monitor_id: str,
        principal: Principal = Depends(get_principal),
    ) -> dict[str, Any]:
        assert_workspace_access(principal, workspace_id)
        assert_owner(principal, "xóa quy tắc theo dõi")
        if not monitor_store.delete_monitor(workspace_id, monitor_id):
            raise HTTPException(status_code=404, detail="Monitor not found.")
        return {"deleted": True, "monitor_id": monitor_id}
