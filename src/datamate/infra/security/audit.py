"""Workspace-scoped Security & Analytics Audit Log Store (SQLite WAL, Postgres-compatible schema)."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Literal

from pydantic import BaseModel, Field


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class AuditEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: f"aud_{uuid.uuid4().hex[:12]}")
    workspace_id: str
    user_id: str
    role_id: str
    action: str
    status: Literal["ok", "denied", "error"] = "ok"
    summary: str = ""
    tables_used: list[str] = Field(default_factory=list)
    trace_id: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)


class AuditLogStore:
    """Append-only workspace audit trail for queries, SQL execution, RBAC edits, logins & syncs."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path, timeout=30.0)
        con.row_factory = sqlite3.Row
        try:
            con.execute("PRAGMA synchronous=NORMAL;")
            con.execute("PRAGMA busy_timeout=30000;")
            with con:
                yield con
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS audit_events (
                    event_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    status TEXT NOT NULL,
                    summary TEXT NOT NULL DEFAULT '',
                    tables_used_json TEXT NOT NULL DEFAULT '[]',
                    trace_id TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_audit_ws_created
                    ON audit_events (workspace_id, created_at DESC);
                """
            )

    def record(
        self,
        *,
        workspace_id: str,
        user_id: str,
        role_id: str,
        action: str,
        status: Literal["ok", "denied", "error"] = "ok",
        summary: str = "",
        tables_used: list[str] | None = None,
        trace_id: str | None = None,
    ) -> AuditEvent:
        ev = AuditEvent(
            workspace_id=workspace_id,
            user_id=user_id,
            role_id=role_id,
            action=action,
            status=status,
            summary=summary[:600],
            tables_used=list(tables_used or []),
            trace_id=trace_id,
        )
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO audit_events (
                    event_id, workspace_id, user_id, role_id, action, status,
                    summary, tables_used_json, trace_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ev.event_id,
                    ev.workspace_id,
                    ev.user_id,
                    ev.role_id,
                    ev.action,
                    ev.status,
                    ev.summary,
                    json.dumps(ev.tables_used, ensure_ascii=False),
                    ev.trace_id,
                    ev.created_at,
                ),
            )
        return ev

    def list_events(
        self,
        *,
        workspace_id: str,
        limit: int = 100,
        action: str | None = None,
    ) -> list[AuditEvent]:
        with self._connect() as con:
            if action:
                rows = con.execute(
                    """
                    SELECT * FROM audit_events
                    WHERE workspace_id = ? AND action = ?
                    ORDER BY created_at DESC LIMIT ?
                    """,
                    (workspace_id, action, limit),
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT * FROM audit_events
                    WHERE workspace_id = ?
                    ORDER BY created_at DESC LIMIT ?
                    """,
                    (workspace_id, limit),
                ).fetchall()
        return [
            AuditEvent(
                event_id=str(r["event_id"]),
                workspace_id=str(r["workspace_id"]),
                user_id=str(r["user_id"]),
                role_id=str(r["role_id"]),
                action=str(r["action"]),
                status=r["status"],
                summary=str(r["summary"] or ""),
                tables_used=json.loads(r["tables_used_json"] or "[]"),
                trace_id=r["trace_id"],
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]
