"""Production FastAPI + SSE Streaming API with Zero-Trust Auth, Chat History, RBAC Admin, Async Queue & Connectors."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import tempfile
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, AsyncIterator, Literal, Protocol, runtime_checkable
from urllib.parse import urlparse

from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, Request, Response, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.agent.tools.rls_cache import get_rls_cache
from datamate.agent.tools.sandbox import create_ephemeral_rls_connection, readonly_duckdb_config
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.security import AgentEvent, Principal
from datamate.infra.auth.service import AuthService
from datamate.infra.observability.metrics import get_metrics
from datamate.infra.observability.online_eval import OnlineEvalRecorder
from datamate.infra.security.audit import AuditLogStore
from datamate.infra.security.ratelimit import SlidingWindowRateLimiter
from datamate.infra.storage.backup import purge_workspace_data
from datamate.ingestion.connectors.base import ConnectorKind
from datamate.ingestion.connectors.manager import ConnectorManager
from datamate.ingestion.merge import DataReductionConfirmationRequired, UnsupportedUpsertError
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncIngestQueue
from datamate.ingestion.rbac import WorkspaceRBACPolicy
from datamate.ingestion.reconcile import ReconciliationError
from datamate.interfaces.api.enterprise_routes import register_enterprise_routes


@runtime_checkable
class UserResolver(Protocol):
    """Resolve authenticated Principal from HTTP Authorization header (pluggable JWT/OIDC/API key)."""

    def resolve(self, authorization: str | None) -> Principal: ...


class StaticTokenUserResolver:
    """Bearer-token resolver for self-hosted deployments & automated security tests."""

    def __init__(self, tokens: dict[str, Principal]) -> None:
        self._tokens = dict(tokens)

    def resolve(self, authorization: str | None) -> Principal:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="Missing or malformed Bearer token.")
        token = authorization.split(" ", 1)[1].strip()
        principal = self._tokens.get(token)
        if principal is None:
            raise HTTPException(status_code=401, detail="Invalid or expired credentials.")
        return principal


class RegisterRequest(BaseModel):
    email: str = Field(min_length=3, max_length=200)
    password: str = Field(min_length=6, max_length=128)
    display_name: str = Field(min_length=1, max_length=120)
    workspace_name: str | None = Field(default=None, max_length=120)


class LoginRequest(BaseModel):
    email: str = Field(min_length=3, max_length=200)
    password: str = Field(min_length=1, max_length=128)
    workspace_id: str | None = None


class CreateMemberRequest(BaseModel):
    email: str = Field(min_length=3, max_length=200)
    display_name: str = Field(min_length=1, max_length=120)
    password: str | None = Field(default=None, max_length=128)
    role_id: str = Field(default="operator", min_length=1, max_length=64)
    allowed_tags: list[str] | None = None
    row_filters: dict[str, list[str]] = Field(default_factory=dict)
    ui_can_view_sql: bool = False
    allow_python_sandbox: bool = True


class UpdateMemberRequest(BaseModel):
    role_id: str | None = None
    allowed_tags: list[str] | None = None
    row_filters: dict[str, list[str]] | None = None
    ui_can_view_sql: bool | None = None
    allow_python_sandbox: bool | None = None


class CreateConnectorRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    kind: ConnectorKind
    config: dict[str, Any] = Field(default_factory=dict)
    sync_interval_minutes: int = Field(default=0, ge=0, le=10080)
    ingest_mode: str = Field(default="full_replace")


class QueryRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    as_of_date: str | None = None
    conversation_id: str | None = None
    business_rules_text: str = ""


class ClarifyRequest(BaseModel):
    clarification_id: str = Field(min_length=1)
    chosen_option: str = Field(min_length=1, max_length=1000)
    scope: Literal["session_only", "workspace_default"] = "session_only"
    business_rules_text: str = ""


class FeedbackRequest(BaseModel):
    rating: Literal["up", "down"]
    note: str = Field(default="", max_length=1000)
    promote_to_vqr: bool = Field(default=False)
    vqr_required_tags: list[str] = Field(default_factory=list)


class RollbackRequest(BaseModel):
    target_snapshot_id: str | None = None
    reason: str = "api_rollback"


def _sse_frame(event_type: str, payload: dict[str, Any]) -> str:
    return f"event: {event_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _safe_url_host(url: str) -> str:
    try:
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}" if parsed.netloc else url
    except Exception:
        return "configured"


def create_app(
    *,
    pipeline: IngestPipeline,
    agent: DataMateAgent,
    user_resolver: UserResolver,
    max_concurrent_per_workspace: int = 2,
    ui_presets: list[dict[str, str]] | None = None,
    default_as_of_date: str | None = None,
    auth_service: AuthService | None = None,
    ingest_queue: AsyncIngestQueue | None = None,
    connector_manager: ConnectorManager | None = None,
    audit_store: AuditLogStore | None = None,
    rate_limiter: SlidingWindowRateLimiter | None = None,
    static_dist_dir: Path | None = None,
) -> FastAPI:
    """Create configured DataMate FastAPI application with Auth, History, RBAC, Async Queue, Connectors & Web UI."""
    import duckdb

    web_root = Path(__file__).resolve().parent / "web"
    dist_dir = static_dist_dir or (web_root / "dist")
    legacy_index = web_root / "index.html"

    queue = ingest_queue or AsyncIngestQueue(pipeline, max_workers=2)
    audit = audit_store or AuditLogStore(pipeline.config.data_root / "audit.sqlite")
    rl_enabled = os.getenv("DATAMATE_RATE_LIMIT_ENABLED", "true").lower() in ("1", "true", "yes")
    limiter = rate_limiter or SlidingWindowRateLimiter(enabled=rl_enabled)
    query_rl_per_min = int(os.getenv("DATAMATE_RATE_LIMIT_QUERY_PER_MIN", "300"))
    auth_rl_per_min = int(os.getenv("DATAMATE_RATE_LIMIT_AUTH_PER_MIN", "60"))

    app = FastAPI(
        title="DataMate Self-Hosted Analytics API",
        version="1.2.0",
        docs_url="/docs",
    )
    if (dist_dir / "assets").is_dir():
        app.mount("/assets", StaticFiles(directory=str(dist_dir / "assets")), name="web-assets")

    semaphores: dict[str, asyncio.Semaphore] = defaultdict(
        lambda: asyncio.Semaphore(max_concurrent_per_workspace)
    )
    online_eval = OnlineEvalRecorder(pipeline.config.data_root)

    def _get_principal(authorization: str | None = Header(default=None)) -> Principal:
        return user_resolver.resolve(authorization)

    def _assert_workspace_access(principal: Principal, workspace_id: str) -> None:
        if principal.workspace_id != workspace_id:
            raise HTTPException(
                status_code=403,
                detail=f"Forbidden: caller belongs to workspace '{principal.workspace_id}', not '{workspace_id}'.",
            )

    def _assert_owner(principal: Principal, action: str) -> None:
        if not principal.is_owner:
            raise HTTPException(status_code=403, detail=f"Chỉ chủ cửa hàng (owner) mới có quyền {action}.")

    def _open_principal_db(workspace_id: str, principal: Principal):
        snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
        if snap is None:
            return None, None
        manifest = SnapshotManifest.model_validate(snap["manifest"])
        if manifest.role_duckdb_keys and principal.role_id in manifest.role_duckdb_keys:
            db_key = manifest.role_duckdb_keys[principal.role_id]
        elif principal.is_owner:
            db_key = manifest.gold_duckdb_key
        else:
            raise HTTPException(
                status_code=403,
                detail=f"Role '{principal.role_id}' has no materialized RBAC database in active snapshot.",
            )
        db_path = pipeline.object_store.resolve_path(db_key)
        if principal.row_filters:
            con = create_ephemeral_rls_connection(db_path, row_filters=principal.row_filters)
        else:
            con = duckdb.connect(str(db_path), read_only=True, config=readonly_duckdb_config())
        return manifest, con

    @app.get("/", response_class=HTMLResponse)
    def web_ui() -> HTMLResponse:
        built_index = dist_dir / "index.html"
        if built_index.is_file():
            return HTMLResponse(built_index.read_text(encoding="utf-8"))
        if legacy_index.is_file():
            return HTMLResponse(legacy_index.read_text(encoding="utf-8"))
        return HTMLResponse("<h1>DataMate API Running</h1><p>Open <a href='/docs'>/docs</a></p>")

    @app.get("/v1/ui/presets")
    def get_ui_presets() -> dict[str, Any]:
        return {
            "presets": ui_presets or [],
            "default_as_of_date": default_as_of_date or dt.date.today().isoformat(),
            "auth_enabled": auth_service is not None,
        }

    # --- Pillar 1: Self-Hosted Authentication ---

    @app.post("/v1/auth/register")
    def auth_register(body: RegisterRequest, request: Request) -> dict[str, Any]:
        if auth_service is None:
            raise HTTPException(status_code=501, detail="Auth service is not enabled on this server.")
        ip = request.client.host if request.client else "unknown"
        ok_rl, retry_s = limiter.check(f"reg:{ip}", limit=auth_rl_per_min, window_seconds=60.0)
        if not ok_rl:
            raise HTTPException(status_code=429, detail="Quá giới hạn đăng ký.", headers={"Retry-After": str(retry_s)})
        try:
            token, user, ws, principal = auth_service.register(
                email=body.email,
                password=body.password,
                display_name=body.display_name,
                workspace_name=body.workspace_name,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        audit.record(
            workspace_id=ws.workspace_id,
            user_id=user.user_id,
            role_id="owner",
            action="auth_register",
            status="ok",
            summary=f"Registered owner {user.email}",
        )
        return {
            "access_token": token,
            "token_type": "bearer",
            "user": user.model_dump(),
            "workspace": ws.model_dump(),
            "principal": principal.model_dump(),
        }

    @app.post("/v1/auth/login")
    def auth_login(body: LoginRequest, request: Request) -> dict[str, Any]:
        if auth_service is None:
            raise HTTPException(status_code=501, detail="Auth service is not enabled on this server.")
        ip = request.client.host if request.client else "unknown"
        ok_rl, retry_s = limiter.check(f"login:{ip}", limit=auth_rl_per_min, window_seconds=60.0)
        if not ok_rl:
            raise HTTPException(status_code=429, detail="Quá giới hạn đăng nhập. Thử lại sau.", headers={"Retry-After": str(retry_s)})
        try:
            token, user, workspaces, principal = auth_service.login(
                email=body.email,
                password=body.password,
                workspace_id=body.workspace_id,
            )
        except (ValueError, PermissionError) as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc
        audit.record(
            workspace_id=principal.workspace_id,
            user_id=user.user_id,
            role_id=principal.role_id,
            action="auth_login",
            status="ok",
            summary=f"Login {user.email}",
        )
        return {
            "access_token": token,
            "token_type": "bearer",
            "user": user.model_dump(),
            "workspaces": [w.model_dump() for w in workspaces],
            "workspace_id": principal.workspace_id,
            "principal": principal.model_dump(),
        }

    @app.post("/v1/auth/logout")
    def auth_logout(authorization: str | None = Header(default=None)) -> dict[str, Any]:
        if auth_service is not None and authorization and authorization.lower().startswith("bearer "):
            auth_service.revoke_token(authorization.split(" ", 1)[1].strip())
        return {"ok": True}

    @app.get("/v1/auth/me")
    def auth_me(principal: Principal = Depends(_get_principal)) -> dict[str, Any]:
        user_dump: dict[str, Any] | None = None
        if auth_service is not None:
            u = auth_service.get_user(principal.user_id)
            if u is not None:
                user_dump = u.model_dump()
        return {
            "user": user_dump,
            "workspace_id": principal.workspace_id,
            "principal": principal.model_dump(),
        }

    # --- Health, Metrics & System Runtime Status ---

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> dict[str, str]:
        return {"status": "ready"}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return get_metrics().render_prometheus()

    @app.get("/v1/workspaces/{workspace_id}/eval/online-summary")
    def get_online_eval_summary(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem báo cáo Online Evaluation")
        return {"workspace_id": workspace_id, **online_eval.summarize(workspace_id=workspace_id)}

    @app.get("/v1/system/status")
    def system_status(principal: Principal = Depends(_get_principal)) -> dict[str, Any]:
        cfg = pipeline.config
        return {
            "version": app.version,
            "storage_backend": cfg.storage.backend,
            "catalog_backend": cfg.catalog.backend,
            "llm_endpoint": _safe_url_host(cfg.model.base_url),
            "llm_model": cfg.model.model_name,
            "async_queue_enabled": True,
            "connectors_enabled": connector_manager is not None,
            "auth_enabled": auth_service is not None,
            "workspace_id": principal.workspace_id,
            "role_id": principal.role_id,
        }

    # --- Workspace Status, Table Preview & Snapshots ---

    @app.get("/v1/workspaces/{workspace_id}/status")
    def workspace_status(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        manifest, con = _open_principal_db(workspace_id, principal)
        if manifest is None or con is None:
            return {
                "workspace_id": workspace_id,
                "active_snapshot_id": None,
                "schema_hash": None,
                "rbac_policy_version": principal.rbac_policy_version,
                "tables": [],
                "principal": principal.model_dump(),
            }
        tables: list[dict[str, Any]] = []
        try:
            for tname, rcnt in con.execute(
                "SELECT table_name, row_count FROM _dm_semantic_tables ORDER BY row_count DESC"
            ).fetchall():
                t_str = str(tname)
                cols = [
                    {
                        "column_name": str(r[0]),
                        "original_name": str(r[1] or r[0]),
                        "inferred_type": str(r[2] or "text"),
                        "distinct_count": int(r[3] or 0),
                    }
                    for r in con.execute(
                        "SELECT column_name, original_column_name, inferred_type, distinct_count "
                        "FROM _dm_table_catalog WHERE table_name = ? ORDER BY column_name",
                        [t_str],
                    ).fetchall()
                ]
                # Count visible rows inside RLS-filtered connection
                q_t = '"' + t_str.replace('"', '""') + '"'
                try:
                    vis_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_t}").fetchone()[0])
                except Exception:
                    vis_rows = int(rcnt or 0)
                tables.append({"table_name": t_str, "row_count": vis_rows, "columns": cols})
        finally:
            con.close()
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": manifest.snapshot_id,
            "schema_hash": manifest.schema_hash,
            "rbac_policy_version": manifest.rbac_policy_version or principal.rbac_policy_version,
            "tables": tables,
            "principal": principal.model_dump(),
        }

    @app.get("/v1/workspaces/{workspace_id}/tables/{table_name}/preview")
    def table_preview(
        workspace_id: str,
        table_name: str,
        limit: int = 25,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        safe_limit = max(1, min(100, int(limit)))
        manifest, con = _open_principal_db(workspace_id, principal)
        if manifest is None or con is None:
            raise HTTPException(status_code=404, detail="Workspace chưa có dữ liệu.")
        try:
            allowed = {
                str(r[0]): str(r[0])
                for r in con.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'main' AND NOT starts_with(table_name, '_dm_')"
                ).fetchall()
            }
            if table_name not in allowed:
                raise HTTPException(status_code=404, detail=f"Bảng '{table_name}' không tồn tại hoặc không được cấp quyền.")
            qt = '"' + table_name.replace('"', '""') + '"'
            cur = con.execute(f"SELECT * FROM {qt} LIMIT {safe_limit}")
            cols = [d[0] for d in (cur.description or []) if not str(d[0]).startswith("_dm_")]
            raw_rows = cur.fetchall()
            col_indices = [i for i, d in enumerate(cur.description or []) if not str(d[0]).startswith("_dm_")]
            rows = [
                [r[i].isoformat() if hasattr(r[i], "isoformat") else r[i] for i in col_indices]
                for r in raw_rows
            ]
            total_rows = int(con.execute(f"SELECT COUNT(*) FROM {qt}").fetchone()[0])
            return {
                "table_name": table_name,
                "columns": cols,
                "rows": rows,
                "total_rows": total_rows,
            }
        finally:
            con.close()

    @app.get("/v1/workspaces/{workspace_id}/snapshots")
    def list_workspace_snapshots(
        workspace_id: str,
        limit: int = 20,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem lịch sử snapshot")
        active = pipeline.catalog_store.get_active_snapshot(workspace_id)
        active_id = active["snapshot_id"] if active else None
        snaps = pipeline.catalog_store.list_snapshots(workspace_id, limit=min(50, max(1, limit)))
        return {
            "active_snapshot_id": active_id,
            "snapshots": [
                {
                    "snapshot_id": s["snapshot_id"],
                    "publish_status": s["publish_status"],
                    "is_active": s["snapshot_id"] == active_id,
                    "schema_hash": s["schema_hash"],
                    "created_at": s["created_at"],
                    "tables_count": len((s.get("manifest") or {}).get("silver_tables") or []),
                    "dq_status": (s.get("dq_report") or {}).get("overall_status"),
                    "rbac_policy_version": (s.get("manifest") or {}).get("rbac_policy_version"),
                }
                for s in snaps
            ],
        }

    # --- Pillar 1: Persistent Conversation History ---

    @app.get("/v1/workspaces/{workspace_id}/conversations")
    def list_conversations_endpoint(
        workspace_id: str,
        limit: int = 50,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        if agent.memory_store is None:
            return {"conversations": []}
        items = agent.memory_store.list_conversations(principal=principal, limit=min(100, max(1, limit)))
        return {"conversations": [c.model_dump() for c in items]}

    @app.get("/v1/conversations/{conversation_id}/turns")
    def get_conversation_turns_endpoint(
        conversation_id: str,
        limit: int = 100,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        if agent.memory_store is None:
            return {"conversation_id": conversation_id, "turns": []}
        try:
            turns = agent.memory_store.list_recent_turns(
                conversation_id=conversation_id,
                principal=principal,
                limit=min(200, max(1, limit)),
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        out_turns: list[dict[str, Any]] = []
        for t in turns:
            d = t.model_dump()
            if not principal.ui_can_view_sql:
                d["verified_sql"] = None
            out_turns.append(d)
        return {"conversation_id": conversation_id, "turns": out_turns}

    @app.delete("/v1/conversations/{conversation_id}")
    def delete_conversation_endpoint(
        conversation_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        try:
            deleted = agent.memory_store.delete_conversation(
                conversation_id=conversation_id,
                principal=principal,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        if not deleted:
            raise HTTPException(status_code=404, detail="Conversation not found.")
        return {"deleted": True, "conversation_id": conversation_id}

    # --- Pillar 1: Team & RBAC/RLS Admin Endpoints (Owner-Only) ---

    @app.get("/v1/workspaces/{workspace_id}/members")
    def list_members_endpoint(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "quản lý thành viên")
        if auth_service is None:
            return {"members": []}
        return {"members": [m.model_dump() for m in auth_service.list_members(workspace_id)]}

    @app.post("/v1/workspaces/{workspace_id}/members", status_code=201)
    def add_member_endpoint(
        workspace_id: str,
        body: CreateMemberRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "thêm thành viên")
        if auth_service is None:
            raise HTTPException(status_code=501, detail="Auth service is not enabled.")
        try:
            member = auth_service.add_member(
                workspace_id=workspace_id,
                email=body.email,
                display_name=body.display_name,
                password=body.password,
                role_id=body.role_id,
                allowed_tags=body.allowed_tags,
                row_filters=body.row_filters,
                ui_can_view_sql=body.ui_can_view_sql,
                allow_python_sandbox=body.allow_python_sandbox,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"member": member.model_dump()}

    @app.patch("/v1/workspaces/{workspace_id}/members/{user_id}")
    def update_member_endpoint(
        workspace_id: str,
        user_id: str,
        body: UpdateMemberRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "cập nhật phân quyền thành viên")
        if auth_service is None:
            raise HTTPException(status_code=501, detail="Auth service is not enabled.")
        try:
            member = auth_service.update_member(
                workspace_id=workspace_id,
                user_id=user_id,
                role_id=body.role_id,
                allowed_tags=body.allowed_tags,
                row_filters=body.row_filters,
                ui_can_view_sql=body.ui_can_view_sql,
                allow_python_sandbox=body.allow_python_sandbox,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return {"member": member.model_dump()}

    @app.delete("/v1/workspaces/{workspace_id}/members/{user_id}")
    def delete_member_endpoint(
        workspace_id: str,
        user_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xóa thành viên")
        if auth_service is None:
            raise HTTPException(status_code=501, detail="Auth service is not enabled.")
        try:
            removed = auth_service.remove_member(workspace_id=workspace_id, user_id=user_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not removed:
            raise HTTPException(status_code=404, detail="Member not found.")
        return {"deleted": True, "user_id": user_id}

    @app.get("/v1/workspaces/{workspace_id}/rbac-policy")
    def get_rbac_policy_endpoint(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem chính sách phân quyền cột")
        return pipeline.get_workspace_rbac_state(workspace_id)

    @app.put("/v1/workspaces/{workspace_id}/rbac-policy")
    async def put_rbac_policy_endpoint(
        workspace_id: str,
        body: WorkspaceRBACPolicy,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "cập nhật chính sách phân quyền cột")
        try:
            res = await asyncio.to_thread(
                pipeline.apply_rbac_policy,
                workspace_id=workspace_id,
                policy=body,
            )
            audit.record(
                workspace_id=workspace_id,
                user_id=principal.user_id,
                role_id=principal.role_id,
                action="rbac_policy_update",
                status="ok",
                summary=f"Applied {res.get('rbac_policy_version')} ({len(res.get('roles_materialized', []))} roles)",
            )
            return res
        except ReconciliationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    # --- Query & Streaming SSE ---

    @app.post("/v1/workspaces/{workspace_id}/query")
    async def query_workspace(
        workspace_id: str,
        body: QueryRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        ok_rl, retry_s = limiter.check(
            f"q:{workspace_id}:{principal.user_id}", limit=query_rl_per_min, window_seconds=60.0
        )
        if not ok_rl:
            raise HTTPException(status_code=429, detail="Quá giới hạn truy vấn.", headers={"Retry-After": str(retry_s)})
        as_of = body.as_of_date or dt.date.today().isoformat()
        conv_id = body.conversation_id or f"conv_{uuid.uuid4().hex[:12]}"
        async with semaphores[workspace_id]:
            try:
                resp, trace = await asyncio.to_thread(
                    agent.answer_for_workspace,
                    principal=principal,
                    question=body.question,
                    as_of_date=as_of,
                    catalog_store=pipeline.catalog_store,
                    object_store=pipeline.object_store,
                    conversation_id=conv_id,
                    business_rules_text=body.business_rules_text,
                )
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except PermissionError as exc:
                audit.record(
                    workspace_id=workspace_id,
                    user_id=principal.user_id,
                    role_id=principal.role_id,
                    action="query",
                    status="denied",
                    summary=body.question[:200],
                )
                raise HTTPException(status_code=403, detail=str(exc)) from exc
        audit.record(
            workspace_id=workspace_id,
            user_id=principal.user_id,
            role_id=principal.role_id,
            action="query",
            status="ok" if resp.status.value in ("answered", "clarification_required", "missing_data") else "error",
            summary=f"[{resp.status.value}] {body.question[:180]}",
            tables_used=(resp.evidence.tables_used if resp.evidence else []),
            trace_id=trace.trace_id,
        )
        resp_dump = resp.model_dump()
        trace_sum = {
            "trace_id": trace.trace_id,
            "total_duration_ms": trace.total_duration_ms,
            "llm_calls": trace.llm_calls,
            "tool_calls": trace.tool_calls,
        }
        online_eval.score_and_record_async(
            workspace_id=workspace_id,
            role_id=principal.role_id,
            question=body.question,
            response_dict=resp_dump,
            trace_summary=trace_sum,
        )
        return {
            "response": resp_dump,
            "trace_summary": trace_sum,
        }

    @app.post("/v1/workspaces/{workspace_id}/query/stream")
    async def query_workspace_stream(
        workspace_id: str,
        body: QueryRequest,
        request: Request,
        principal: Principal = Depends(_get_principal),
    ) -> StreamingResponse:
        _assert_workspace_access(principal, workspace_id)
        as_of = body.as_of_date or dt.date.today().isoformat()
        conv_id = body.conversation_id or f"conv_{uuid.uuid4().hex[:12]}"

        async def _event_generator() -> AsyncIterator[str]:
            loop = asyncio.get_running_loop()
            ev_queue: asyncio.Queue[tuple[str, dict[str, Any]] | None] = asyncio.Queue()

            def _on_event(ev: AgentEvent) -> None:
                loop.call_soon_threadsafe(ev_queue.put_nowait, (ev.event_type, ev.model_dump()))

            async def _run_agent() -> None:
                try:
                    async with semaphores[workspace_id]:
                        resp, _ = await asyncio.to_thread(
                            agent.answer_for_workspace,
                            principal=principal,
                            question=body.question,
                            as_of_date=as_of,
                            catalog_store=pipeline.catalog_store,
                            object_store=pipeline.object_store,
                            conversation_id=conv_id,
                            business_rules_text=body.business_rules_text,
                            event_callback=_on_event,
                        )
                        await ev_queue.put(("response", resp.model_dump()))
                except (KeyError, PermissionError) as exc:
                    await ev_queue.put(("error", {"error": str(exc)}))
                except Exception as exc:
                    await ev_queue.put(("error", {"error": type(exc).__name__}))
                finally:
                    await ev_queue.put(None)

            task = asyncio.create_task(_run_agent())
            try:
                while True:
                    if await request.is_disconnected():
                        task.cancel()
                        break
                    item = await ev_queue.get()
                    if item is None:
                        break
                    ev_type, payload = item
                    yield _sse_frame(ev_type, payload)
            finally:
                if not task.done():
                    task.cancel()

        return StreamingResponse(_event_generator(), media_type="text/event-stream")

    @app.post("/v1/conversations/{conversation_id}/clarify")
    async def resume_clarification_endpoint(
        conversation_id: str,
        body: ClarifyRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        async with semaphores[principal.workspace_id]:
            try:
                resp, trace = await asyncio.to_thread(
                    agent.resume_clarification,
                    principal=principal,
                    clarification_id=body.clarification_id,
                    chosen_option=body.chosen_option,
                    scope=body.scope,
                    catalog_store=pipeline.catalog_store,
                    object_store=pipeline.object_store,
                    business_rules_text=body.business_rules_text,
                )
            except KeyError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except PermissionError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
        if resp.conversation_id and resp.conversation_id != conversation_id:
            raise HTTPException(status_code=400, detail="Clarification does not belong to this conversation.")
        return {
            "response": resp.model_dump(),
            "trace_id": trace.trace_id,
        }

    @app.post("/v1/conversations/{conversation_id}/turns/{turn_id}/feedback")
    def submit_feedback(
        conversation_id: str,
        turn_id: str,
        body: FeedbackRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        if agent.memory_store is None:
            raise HTTPException(status_code=503, detail="Memory store is not configured.")
        try:
            fb = agent.memory_store.save_feedback(
                conversation_id=conversation_id,
                turn_id=turn_id,
                principal=principal,
                rating=body.rating,
                note=body.note,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        get_metrics().inc("datamate_agent_feedback_total", labels={"rating": body.rating})
        online_eval.record_user_feedback(
            workspace_id=principal.workspace_id,
            turn_id=turn_id,
            rating=body.rating,
            note=body.note,
        )
        promoted_asset_id: str | None = None
        if body.rating == "up" and body.promote_to_vqr:
            if not principal.can_approve_workspace_rules:
                raise HTTPException(
                    status_code=403,
                    detail="Only workspace owners/admins may promote verified turns to VQR.",
                )
            snap = pipeline.catalog_store.get_active_snapshot(principal.workspace_id)
            if snap is not None:
                asset = agent.memory_store.promote_turn_to_vqr(
                    turn_id=turn_id,
                    principal=principal,
                    schema_hash=str(snap["schema_hash"]),
                    required_tags=body.vqr_required_tags or None,
                )
                if asset is not None:
                    promoted_asset_id = asset.asset_id
                    get_metrics().inc("datamate_agent_vqr_promotions_total")
        out = fb.model_dump()
        if promoted_asset_id:
            out["promoted_vqr_asset_id"] = promoted_asset_id
        return out

    # --- Pillar 2: Sync & Async Ingest Queue + Job Polling ---

    @app.post("/v1/workspaces/{workspace_id}/ingest")
    async def ingest_workspace_files(
        workspace_id: str,
        files: list[UploadFile] = File(...),
        ingest_mode: str = Form(default="auto"),
        confirm_data_reduction: bool = Form(default=False),
        async_mode: bool = Form(default=False),
        principal: Principal = Depends(_get_principal),
    ) -> Response:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "nạp dữ liệu")

        payloads: list[tuple[str, bytes]] = []
        for up in files:
            fname = Path(up.filename or "upload.csv").name
            payloads.append((fname, await up.read()))

        if async_mode:
            meta = queue.submit_files(
                workspace_id=workspace_id,
                file_payloads=payloads,
                source_type="upload",
                ingest_mode=ingest_mode,
                confirm_data_reduction=confirm_data_reduction,
            )
            return JSONResponse(
                status_code=202,
                content={
                    "job_id": meta.job_id,
                    "state": meta.state,
                    "source_label": meta.source_label,
                    "status_url": f"/v1/workspaces/{workspace_id}/jobs/{meta.job_id}",
                },
            )

        with tempfile.TemporaryDirectory(prefix="dm_api_upload_") as td:
            tdp = Path(td)
            staged: list[tuple[str, Path]] = []
            for fname, raw in payloads:
                dst = tdp / fname
                dst.write_bytes(raw)
                staged.append((fname, dst))
            try:
                manifest, dq = await asyncio.to_thread(
                    pipeline.ingest_files,
                    workspace_id=workspace_id,
                    input_files=staged,
                    ingest_mode=ingest_mode,
                    confirm_data_reduction=confirm_data_reduction,
                )
            except DataReductionConfirmationRequired as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except (UnsupportedUpsertError, ReconciliationError, ValueError) as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        # Also fire post-publish Watchdog + Monitor auto-scan hook on synchronous ingest!
        await asyncio.to_thread(queue.fire_post_publish_hooks, workspace_id, manifest.snapshot_id)
        return JSONResponse(
            status_code=200,
            content={
                "snapshot_id": manifest.snapshot_id,
                "dq_status": dq.overall_status,
                "tables": len(manifest.silver_tables),
            },
        )

    @app.get("/v1/workspaces/{workspace_id}/jobs")
    def list_workspace_jobs(
        workspace_id: str,
        limit: int = 25,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem tiến trình nạp dữ liệu")
        return {"jobs": queue.list_jobs(workspace_id, limit=min(100, max(1, limit)))}

    @app.get("/v1/workspaces/{workspace_id}/jobs/{job_id}")
    def get_workspace_job(
        workspace_id: str,
        job_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem tiến trình nạp dữ liệu")
        job = queue.get_job(workspace_id, job_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' không tồn tại.")
        return {"job": job}

    # --- Pillar 3: Auto-Sync Connectors (Google Sheets / KiotViet / Sapo) ---

    @app.get("/v1/workspaces/{workspace_id}/connectors")
    def list_connectors_endpoint(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xem kết nối nguồn dữ liệu")
        if connector_manager is None:
            return {"connectors": []}
        return {
            "connectors": [c.to_public_view().model_dump() for c in connector_manager.list_connectors(workspace_id)]
        }

    @app.post("/v1/workspaces/{workspace_id}/connectors", status_code=201)
    def create_connector_endpoint(
        workspace_id: str,
        body: CreateConnectorRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "tạo kết nối nguồn dữ liệu")
        if connector_manager is None:
            raise HTTPException(status_code=501, detail="Connector manager is not enabled.")
        try:
            rec = connector_manager.create_connector(
                workspace_id=workspace_id,
                name=body.name,
                kind=body.kind,
                config=body.config,
                sync_interval_minutes=body.sync_interval_minutes,
                ingest_mode=body.ingest_mode,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"connector": rec.to_public_view().model_dump()}

    @app.delete("/v1/workspaces/{workspace_id}/connectors/{connector_id}")
    def delete_connector_endpoint(
        workspace_id: str,
        connector_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xóa kết nối nguồn dữ liệu")
        if connector_manager is None:
            raise HTTPException(status_code=501, detail="Connector manager is not enabled.")
        if not connector_manager.delete_connector(workspace_id, connector_id):
            raise HTTPException(status_code=404, detail="Connector not found.")
        return {"deleted": True, "connector_id": connector_id}

    @app.post("/v1/workspaces/{workspace_id}/connectors/{connector_id}/sync", status_code=202)
    async def sync_connector_endpoint(
        workspace_id: str,
        connector_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "đồng bộ nguồn dữ liệu")
        if connector_manager is None:
            raise HTTPException(status_code=501, detail="Connector manager is not enabled.")
        try:
            job = await asyncio.to_thread(
                connector_manager.trigger_sync,
                workspace_id=workspace_id,
                connector_id=connector_id,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {
            "job_id": job.job_id,
            "state": job.state,
            "source_label": job.source_label,
            "status_url": f"/v1/workspaces/{workspace_id}/jobs/{job.job_id}",
        }

    # --- Rollback & Workspace Purge ---

    @app.post("/v1/workspaces/{workspace_id}/rollback")
    async def rollback_workspace_endpoint(
        workspace_id: str,
        body: RollbackRequest,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "khôi phục snapshot")
        try:
            manifest = await asyncio.to_thread(
                pipeline.rollback_workspace,
                workspace_id=workspace_id,
                target_snapshot_id=body.target_snapshot_id,
                reason=body.reason,
            )
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        get_rls_cache().invalidate_workspace(workspace_id)
        return {"active_snapshot_id": manifest.snapshot_id}

    @app.delete("/v1/workspaces/{workspace_id}")
    def delete_workspace_endpoint(
        workspace_id: str,
        principal: Principal = Depends(_get_principal),
    ) -> dict[str, Any]:
        _assert_workspace_access(principal, workspace_id)
        _assert_owner(principal, "xóa dữ liệu workspace")
        get_rls_cache().invalidate_workspace(workspace_id)
        return purge_workspace_data(
            workspace_id=workspace_id,
            object_store=pipeline.object_store,
            catalog_store=pipeline.catalog_store,
            memory_store=agent.memory_store,
        )

    register_enterprise_routes(
        app,
        pipeline=pipeline,
        agent=agent,
        audit_store=audit,
        rate_limiter=limiter,
        ingest_queue=queue,
        get_principal=_get_principal,
        assert_workspace_access=_assert_workspace_access,
        assert_owner=_assert_owner,
        sql_rate_limit_per_min=query_rl_per_min,
    )

    return app
