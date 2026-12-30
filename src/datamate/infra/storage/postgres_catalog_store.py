"""PostgreSQL CatalogStore implementation with versioned SQL migration runner.

Implements DataMate's `CatalogStore` Protocol for production multi-worker concurrency
using lazy `psycopg` (psycopg v3) imports and strict parameterized queries.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _default_migrations_dir() -> Path:
    # Repo layout: <repo>/src/datamate/infra/storage/postgres_catalog_store.py -> <repo>/migrations
    return Path(__file__).resolve().parents[4] / "migrations"


class PostgresCatalogStore:
    """Production PostgreSQL metadata & WAP catalog store with versioned SQL migrations."""

    def __init__(
        self,
        dsn: str,
        *,
        migrations_dir: Path | None = None,
        auto_migrate: bool = True,
    ) -> None:
        self._dsn = dsn
        self.migrations_dir = migrations_dir or _default_migrations_dir()
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:
            raise ImportError(
                "PostgresCatalogStore requires `psycopg`. Install with: pip install 'datamate[infra]'"
            ) from exc
        self._psycopg = psycopg
        self._dict_row = dict_row

        if auto_migrate:
            self.apply_migrations()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[Any]:
        con = self._psycopg.connect(self._dsn, row_factory=self._dict_row)
        try:
            with con:
                yield con
        finally:
            con.close()

    def apply_migrations(self) -> list[str]:
        """Apply pending `*.sql` migrations in lexical order and record SHA-256 checksums."""
        if not self.migrations_dir.exists():
            raise FileNotFoundError(f"Migrations directory not found: {self.migrations_dir}")
        applied_now: list[str] = []
        sql_files = sorted(p for p in self.migrations_dir.glob("*.sql") if p.is_file())
        with self._connect() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS _dm_schema_migrations (
                    version    TEXT PRIMARY KEY,
                    checksum   TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            existing = {
                str(r["version"]): str(r["checksum"])
                for r in con.execute("SELECT version, checksum FROM _dm_schema_migrations").fetchall()
            }
            for mf in sql_files:
                version = mf.name
                sql_text = mf.read_text(encoding="utf-8")
                checksum = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()
                if version in existing:
                    if existing[version] != checksum:
                        raise RuntimeError(
                            f"Migration checksum drift detected for {version}: "
                            f"db={existing[version][:12]} vs disk={checksum[:12]}"
                        )
                    continue
                con.execute(sql_text)
                con.execute(
                    "INSERT INTO _dm_schema_migrations (version, checksum) VALUES (%s, %s)",
                    (version, checksum),
                )
                applied_now.append(version)
        return applied_now

    def find_snapshot_by_idempotency(
        self, workspace_id: str, idempotency_key: str
    ) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = %s AND idempotency_key = %s AND publish_status = 'published'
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
        now = _utc_now()
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO ingest_jobs (
                    job_id, workspace_id, idempotency_key, trace_id, parser_version,
                    state, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, 'UPLOADED', %s, %s)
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
        now = _utc_now()
        with self._connect() as con:
            con.execute(
                """
                UPDATE ingest_jobs
                SET state = %s,
                    snapshot_id = COALESCE(%s, snapshot_id),
                    error_code = COALESCE(%s, error_code),
                    error_message = COALESCE(%s, error_message),
                    updated_at = %s
                WHERE job_id = %s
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
        now = _utc_now()
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO snapshots (
                    snapshot_id, workspace_id, idempotency_key, parser_version,
                    schema_hash, publish_status, manifest_json, dq_report_json, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)
                ON CONFLICT (snapshot_id) DO UPDATE SET
                    idempotency_key = EXCLUDED.idempotency_key,
                    parser_version = EXCLUDED.parser_version,
                    schema_hash = EXCLUDED.schema_hash,
                    publish_status = EXCLUDED.publish_status,
                    manifest_json = EXCLUDED.manifest_json,
                    dq_report_json = EXCLUDED.dq_report_json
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
        now = _utc_now()
        with self._connect() as con:
            snap = con.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = %s AND snapshot_id = %s",
                (workspace_id, snapshot_id),
            ).fetchone()
            if snap is None:
                raise KeyError(f"Snapshot {snapshot_id!r} not found for workspace {workspace_id!r}")
            ptr = con.execute(
                "SELECT active_snapshot_id FROM workspace_pointers WHERE workspace_id = %s FOR UPDATE",
                (workspace_id,),
            ).fetchone()
            prev_id = ptr["active_snapshot_id"] if ptr else None
            con.execute(
                "UPDATE snapshots SET publish_status = 'published' WHERE workspace_id = %s AND snapshot_id = %s",
                (workspace_id, snapshot_id),
            )
            con.execute(
                """
                INSERT INTO workspace_pointers (
                    workspace_id, active_snapshot_id, previous_snapshot_id, published_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (workspace_id) DO UPDATE SET
                    previous_snapshot_id = CASE
                        WHEN workspace_pointers.active_snapshot_id != EXCLUDED.active_snapshot_id
                        THEN workspace_pointers.active_snapshot_id
                        ELSE workspace_pointers.previous_snapshot_id
                    END,
                    active_snapshot_id = EXCLUDED.active_snapshot_id,
                    published_at = EXCLUDED.published_at,
                    updated_at = EXCLUDED.updated_at
                """,
                (workspace_id, snapshot_id, prev_id if prev_id != snapshot_id else None, now, now),
            )
            con.execute(
                """
                INSERT INTO publish_audit_log (
                    workspace_id, action, from_snapshot_id, to_snapshot_id, reason, created_at
                ) VALUES (%s, 'publish', %s, %s, %s, %s)
                """,
                (workspace_id, prev_id, snapshot_id, reason, now),
            )
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": snapshot_id,
            "previous_snapshot_id": prev_id if prev_id != snapshot_id else None,
            "published_at": now.isoformat(),
        }

    def rollback_snapshot(
        self,
        workspace_id: str,
        target_snapshot_id: str | None = None,
        *,
        reason: str = "manual_rollback",
    ) -> dict[str, Any]:
        now = _utc_now()
        with self._connect() as con:
            ptr = con.execute(
                "SELECT active_snapshot_id, previous_snapshot_id FROM workspace_pointers WHERE workspace_id = %s FOR UPDATE",
                (workspace_id,),
            ).fetchone()
            if ptr is None:
                raise KeyError(f"No published pointer exists for workspace {workspace_id!r}")
            current_id = ptr["active_snapshot_id"]
            chosen_target = target_snapshot_id or ptr["previous_snapshot_id"]
            if not chosen_target:
                raise ValueError(f"No previous snapshot available to rollback for workspace {workspace_id!r}")
            target_row = con.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = %s AND snapshot_id = %s",
                (workspace_id, chosen_target),
            ).fetchone()
            if target_row is None:
                raise KeyError(f"Rollback target snapshot {chosen_target!r} not found for {workspace_id!r}")
            con.execute(
                "UPDATE snapshots SET publish_status = 'rolled_back' WHERE workspace_id = %s AND snapshot_id = %s",
                (workspace_id, current_id),
            )
            con.execute(
                "UPDATE snapshots SET publish_status = 'published' WHERE workspace_id = %s AND snapshot_id = %s",
                (workspace_id, chosen_target),
            )
            con.execute(
                """
                UPDATE workspace_pointers
                SET active_snapshot_id = %s, previous_snapshot_id = %s, updated_at = %s
                WHERE workspace_id = %s
                """,
                (chosen_target, current_id, now, workspace_id),
            )
            con.execute(
                """
                INSERT INTO publish_audit_log (
                    workspace_id, action, from_snapshot_id, to_snapshot_id, reason, created_at
                ) VALUES (%s, 'rollback', %s, %s, %s, %s)
                """,
                (workspace_id, current_id, chosen_target, reason, now),
            )
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": chosen_target,
            "previous_snapshot_id": current_id,
            "rolled_back_at": now.isoformat(),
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
                WHERE p.workspace_id = %s
                """,
                (workspace_id,),
            ).fetchone()
            return self._decode_snapshot(row) if row else None

    def get_latest_snapshot(self, workspace_id: str) -> dict[str, Any] | None:
        active = self.get_active_snapshot(workspace_id)
        if active is not None:
            return active
        with self._connect() as con:
            row = con.execute(
                """
                SELECT snapshot_id, workspace_id, idempotency_key, parser_version,
                       schema_hash, publish_status, manifest_json, dq_report_json, created_at
                FROM snapshots
                WHERE workspace_id = %s AND publish_status = 'published'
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
                WHERE workspace_id = %s AND snapshot_id = %s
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
                WHERE workspace_id = %s
                ORDER BY created_at DESC
                LIMIT %s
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
                WHERE workspace_id = %s AND job_id = %s
                """,
                (workspace_id, job_id),
            ).fetchone()
            if row is None:
                return None
            d = dict(row)
            for k in ("created_at", "updated_at"):
                if hasattr(d.get(k), "isoformat"):
                    d[k] = d[k].isoformat()
            return d

    def list_jobs(self, workspace_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute(
                """
                SELECT job_id, workspace_id, idempotency_key, trace_id, parser_version,
                       state, snapshot_id, error_code, error_message, created_at, updated_at
                FROM ingest_jobs
                WHERE workspace_id = %s
                ORDER BY created_at DESC
                LIMIT %s
                """,
                (workspace_id, limit),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                d = dict(r)
                for k in ("created_at", "updated_at"):
                    if hasattr(d.get(k), "isoformat"):
                        d[k] = d[k].isoformat()
                out.append(d)
            return out

    def delete_workspace(self, workspace_id: str) -> dict[str, int]:
        """Hard-delete all catalog metadata for a workspace (GDPR purge)."""
        with self._connect() as con:
            c_ptr = con.execute(
                "DELETE FROM workspace_pointers WHERE workspace_id = %s", (workspace_id,)
            ).rowcount
            c_snaps = con.execute(
                "DELETE FROM snapshots WHERE workspace_id = %s", (workspace_id,)
            ).rowcount
            c_jobs = con.execute(
                "DELETE FROM ingest_jobs WHERE workspace_id = %s", (workspace_id,)
            ).rowcount
            c_aud = con.execute(
                "DELETE FROM publish_audit_log WHERE workspace_id = %s", (workspace_id,)
            ).rowcount
        return {
            "pointers": int(c_ptr or 0),
            "snapshots": int(c_snaps or 0),
            "jobs": int(c_jobs or 0),
            "audit_logs": int(c_aud or 0),
        }

    @staticmethod
    def _decode_snapshot(row: dict[str, Any]) -> dict[str, Any]:
        manifest = row["manifest_json"]
        dq = row["dq_report_json"]
        if isinstance(manifest, str):
            manifest = json.loads(manifest)
        if isinstance(dq, str):
            dq = json.loads(dq)
        created = row["created_at"]
        return {
            "snapshot_id": str(row["snapshot_id"]),
            "workspace_id": str(row["workspace_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "parser_version": str(row["parser_version"]),
            "schema_hash": str(row["schema_hash"]),
            "publish_status": str(row["publish_status"]),
            "manifest": manifest,
            "dq_report": dq,
            "created_at": created.isoformat() if hasattr(created, "isoformat") else str(created),
        }
