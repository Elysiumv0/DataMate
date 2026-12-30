"""CatalogStore protocol and SQLite implementation (Postgres-ready schema) for jobs, snapshots, lineage, and DQ."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Protocol, runtime_checkable


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@runtime_checkable
class CatalogStore(Protocol):
    def find_snapshot_by_idempotency(
        self, workspace_id: str, idempotency_key: str
    ) -> dict[str, Any] | None: ...

    def create_job(
        self,
        *,
        job_id: str,
        workspace_id: str,
        idempotency_key: str,
        trace_id: str,
        parser_version: str,
    ) -> None: ...

    def update_job_state(
        self,
        *,
        job_id: str,
        state: str,
        snapshot_id: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None: ...

    def save_snapshot(
        self,
        *,
        snapshot_id: str,
        workspace_id: str,
        idempotency_key: str,
        parser_version: str,
        schema_hash: str,
        manifest: dict[str, Any],
        dq_report: dict[str, Any],
        publish_status: str = "staging",
    ) -> None: ...

    def publish_snapshot(
        self,
        workspace_id: str,
        snapshot_id: str,
        *,
        reason: str = "reconciliation_passed",
    ) -> dict[str, Any]: ...

    def rollback_snapshot(
        self,
        workspace_id: str,
        target_snapshot_id: str | None = None,
        *,
        reason: str = "manual_rollback",
    ) -> dict[str, Any]: ...

    def get_active_snapshot(self, workspace_id: str) -> dict[str, Any] | None: ...

    def get_latest_snapshot(self, workspace_id: str) -> dict[str, Any] | None: ...

    def get_snapshot(self, workspace_id: str, snapshot_id: str) -> dict[str, Any] | None: ...

    def list_snapshots(self, workspace_id: str, limit: int = 20) -> list[dict[str, Any]]: ...

    def get_job(self, workspace_id: str, job_id: str) -> dict[str, Any] | None: ...

    def list_jobs(self, workspace_id: str, limit: int = 20) -> list[dict[str, Any]]: ...

    def delete_workspace(self, workspace_id: str) -> dict[str, int]: ...


class SQLiteCatalogStore:
    """Tenant-scoped SQLite metadata & lineage catalog (WAL mode, parameterized SQL)."""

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
            con.execute("PRAGMA foreign_keys=ON;")
            with con:
                yield con
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS ingest_jobs (
                    job_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    trace_id TEXT NOT NULL,
                    parser_version TEXT NOT NULL,
                    state TEXT NOT NULL,
                    snapshot_id TEXT,
                    error_code TEXT,
                    error_message TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_ws_created
                    ON ingest_jobs (workspace_id, created_at DESC);

                CREATE TABLE IF NOT EXISTS snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    parser_version TEXT NOT NULL,
                    schema_hash TEXT NOT NULL,
                    publish_status TEXT NOT NULL DEFAULT 'staging',
                    manifest_json TEXT NOT NULL,
                    dq_report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(workspace_id, idempotency_key)
                );
                CREATE INDEX IF NOT EXISTS idx_snapshots_ws_created
                    ON snapshots (workspace_id, created_at DESC);

                CREATE TABLE IF NOT EXISTS workspace_pointers (
                    workspace_id TEXT PRIMARY KEY,
                    active_snapshot_id TEXT NOT NULL,
                    previous_snapshot_id TEXT,
                    published_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS publish_audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    workspace_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    from_snapshot_id TEXT,
                    to_snapshot_id TEXT,
                    reason TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_publish_audit_ws
                    ON publish_audit_log (workspace_id, created_at DESC);
                """
            )
            # Safe forward migration for pre-WAP SQLite databases missing publish_status
            cols = {r[1] for r in con.execute("PRAGMA table_info(snapshots)").fetchall()}
            if "publish_status" not in cols:
                con.execute("ALTER TABLE snapshots ADD COLUMN publish_status TEXT NOT NULL DEFAULT 'published'")

    def find_snapshot_by_idempotency(
        self, workspace_id: str, idempotency_key: str
    ) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = ? AND idempotency_key = ? AND publish_status = 'published'
                """,
                (workspace_id, idempotency_key),
            ).fetchone()
            return self._decode_snapshot(row) if row else None

    def create_job(
        self,
        *,
        job_id: str,
        workspace_id: str,
        idempotency_key: str,
        trace_id: str,
        parser_version: str,
    ) -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO ingest_jobs (
                    job_id, workspace_id, idempotency_key, trace_id, parser_version,
                    state, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'UPLOADED', ?, ?)
                """,
                (job_id, workspace_id, idempotency_key, trace_id, parser_version, now, now),
            )

    def update_job_state(
        self,
        *,
        job_id: str,
        state: str,
        snapshot_id: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                UPDATE ingest_jobs
                SET state = ?,
                    snapshot_id = COALESCE(?, snapshot_id),
                    error_code = COALESCE(?, error_code),
                    error_message = COALESCE(?, error_message),
                    updated_at = ?
                WHERE job_id = ?
                """,
                (state, snapshot_id, error_code, error_message, now, job_id),
            )

    def save_snapshot(
        self,
        *,
        snapshot_id: str,
        workspace_id: str,
        idempotency_key: str,
        parser_version: str,
        schema_hash: str,
        manifest: dict[str, Any],
        dq_report: dict[str, Any],
        publish_status: str = "staging",
    ) -> None:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO snapshots (
                    snapshot_id, workspace_id, idempotency_key, parser_version,
                    schema_hash, publish_status, manifest_json, dq_report_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot_id,
                    workspace_id,
                    idempotency_key,
                    parser_version,
                    schema_hash,
                    publish_status,
                    json.dumps(manifest, ensure_ascii=False),
                    json.dumps(dq_report, ensure_ascii=False),
                    now,
                ),
            )

    def publish_snapshot(
        self,
        workspace_id: str,
        snapshot_id: str,
        *,
        reason: str = "reconciliation_passed",
    ) -> dict[str, Any]:
        """Atomically flip workspace active_snapshot_id pointer (Write-Audit-Publish)."""
        now = _utc_now_iso()
        with self._connect() as con:
            snap = con.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = ? AND snapshot_id = ?",
                (workspace_id, snapshot_id),
            ).fetchone()
            if snap is None:
                raise KeyError(f"Snapshot {snapshot_id!r} not found for workspace {workspace_id!r}")
            ptr = con.execute(
                "SELECT active_snapshot_id FROM workspace_pointers WHERE workspace_id = ?",
                (workspace_id,),
            ).fetchone()
            prev_id = ptr["active_snapshot_id"] if ptr else None
            con.execute(
                "UPDATE snapshots SET publish_status = 'published' WHERE workspace_id = ? AND snapshot_id = ?",
                (workspace_id, snapshot_id),
            )
            con.execute(
                """
                INSERT INTO workspace_pointers (
                    workspace_id, active_snapshot_id, previous_snapshot_id, published_at, updated_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(workspace_id) DO UPDATE SET
                    previous_snapshot_id = CASE
                        WHEN workspace_pointers.active_snapshot_id != excluded.active_snapshot_id
                        THEN workspace_pointers.active_snapshot_id
                        ELSE workspace_pointers.previous_snapshot_id
                    END,
                    active_snapshot_id = excluded.active_snapshot_id,
                    published_at = excluded.published_at,
                    updated_at = excluded.updated_at
                """,
                (workspace_id, snapshot_id, prev_id if prev_id != snapshot_id else None, now, now),
            )
            con.execute(
                """
                INSERT INTO publish_audit_log (
                    workspace_id, action, from_snapshot_id, to_snapshot_id, reason, created_at
                ) VALUES (?, 'publish', ?, ?, ?, ?)
                """,
                (workspace_id, prev_id, snapshot_id, reason, now),
            )
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": snapshot_id,
            "previous_snapshot_id": prev_id if prev_id != snapshot_id else None,
            "published_at": now,
        }

    def rollback_snapshot(
        self,
        workspace_id: str,
        target_snapshot_id: str | None = None,
        *,
        reason: str = "manual_rollback",
    ) -> dict[str, Any]:
        """Atomically revert workspace active_snapshot_id to previous or specified published snapshot."""
        now = _utc_now_iso()
        with self._connect() as con:
            ptr = con.execute(
                "SELECT active_snapshot_id, previous_snapshot_id FROM workspace_pointers WHERE workspace_id = ?",
                (workspace_id,),
            ).fetchone()
            if ptr is None:
                raise KeyError(f"No published pointer exists for workspace {workspace_id!r}")
            current_id = ptr["active_snapshot_id"]
            chosen_target = target_snapshot_id or ptr["previous_snapshot_id"]
            if not chosen_target:
                raise ValueError(f"No previous snapshot available to rollback for workspace {workspace_id!r}")
            target_row = con.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = ? AND snapshot_id = ?",
                (workspace_id, chosen_target),
            ).fetchone()
            if target_row is None:
                raise KeyError(f"Rollback target snapshot {chosen_target!r} not found for {workspace_id!r}")
            con.execute(
                "UPDATE snapshots SET publish_status = 'rolled_back' WHERE workspace_id = ? AND snapshot_id = ?",
                (workspace_id, current_id),
            )
            con.execute(
                "UPDATE snapshots SET publish_status = 'published' WHERE workspace_id = ? AND snapshot_id = ?",
                (workspace_id, chosen_target),
            )
            con.execute(
                """
                UPDATE workspace_pointers
                SET active_snapshot_id = ?, previous_snapshot_id = ?, updated_at = ?
                WHERE workspace_id = ?
                """,
                (chosen_target, current_id, now, workspace_id),
            )
            con.execute(
                """
                INSERT INTO publish_audit_log (
                    workspace_id, action, from_snapshot_id, to_snapshot_id, reason, created_at
                ) VALUES (?, 'rollback', ?, ?, ?, ?)
                """,
                (workspace_id, current_id, chosen_target, reason, now),
            )
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": chosen_target,
            "previous_snapshot_id": current_id,
            "rolled_back_at": now,
        }

    def get_active_snapshot(self, workspace_id: str) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT s.snapshot_id, s.workspace_id, s.idempotency_key, s.parser_version,
                       s.schema_hash, s.publish_status, s.manifest_json, s.dq_report_json, s.created_at
                FROM workspace_pointers p
                JOIN snapshots s
                  ON s.workspace_id = p.workspace_id AND s.snapshot_id = p.active_snapshot_id
                WHERE p.workspace_id = ?
                """,
                (workspace_id,),
            ).fetchone()
            return self._decode_snapshot(row) if row else None

    def get_latest_snapshot(self, workspace_id: str) -> dict[str, Any] | None:
        # Prefer active published pointer; fall back to newest published snapshot for backward compatibility
        active = self.get_active_snapshot(workspace_id)
        if active is not None:
            return active
        with self._connect() as con:
            row = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = ? AND publish_status = 'published'
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (workspace_id,),
            ).fetchone()
            return self._decode_snapshot(row) if row else None

    def get_snapshot(self, workspace_id: str, snapshot_id: str) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = ? AND snapshot_id = ?
                """,
                (workspace_id, snapshot_id),
            ).fetchone()
            return self._decode_snapshot(row) if row else None

    def list_snapshots(self, workspace_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = ?
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (workspace_id, limit),
            ).fetchall()
            return [self._decode_snapshot(r) for r in rows]

    def get_job(self, workspace_id: str, job_id: str) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT job_id, workspace_id, idempotency_key, trace_id, parser_version,
                       state, snapshot_id, error_code, error_message, created_at, updated_at
                FROM ingest_jobs
                WHERE workspace_id = ? AND job_id = ?
                """,
                (workspace_id, job_id),
            ).fetchone()
            return dict(row) if row else None

    def list_jobs(self, workspace_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT job_id, workspace_id, idempotency_key, trace_id, parser_version,
                       state, snapshot_id, error_code, error_message, created_at, updated_at
                FROM ingest_jobs
                WHERE workspace_id = ?
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (workspace_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def delete_workspace(self, workspace_id: str) -> dict[str, int]:
        """Hard-delete all catalog/job/snapshot/audit metadata for a workspace (GDPR purge)."""
        with self._connect() as con:
            c_ptr = con.execute("DELETE FROM workspace_pointers WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_snaps = con.execute("DELETE FROM snapshots WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_jobs = con.execute("DELETE FROM ingest_jobs WHERE workspace_id = ?", (workspace_id,)).rowcount
            c_aud = con.execute("DELETE FROM publish_audit_log WHERE workspace_id = ?", (workspace_id,)).rowcount
        return {
            "pointers": int(c_ptr),
            "snapshots": int(c_snaps),
            "jobs": int(c_jobs),
            "audit_logs": int(c_aud),
        }

    @staticmethod
    def _decode_snapshot(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "snapshot_id": row["snapshot_id"],
            "workspace_id": row["workspace_id"],
            "idempotency_key": row["idempotency_key"],
            "parser_version": row["parser_version"],
            "schema_hash": row["schema_hash"],
            "publish_status": row["publish_status"],
            "manifest": json.loads(row["manifest_json"]),
            "dq_report": json.loads(row["dq_report_json"]),
            "created_at": row["created_at"],
        }
