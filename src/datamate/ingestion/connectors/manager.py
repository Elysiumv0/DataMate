"""Connector persistence store, sync orchestration (via AsyncIngestQueue), and lightweight interval scheduler."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from datamate.infra.observability.logging import get_logger
from datamate.infra.security.crypto import SecretBox, load_or_create_secret_box
from datamate.ingestion.connectors.base import (
    ConnectorConfig,
    ConnectorKind,
    DataConnector,
    utc_now_iso,
)
from datamate.ingestion.connectors.google_sheets import GoogleSheetsConnector
from datamate.ingestion.connectors.vietnam_pos import KiotVietConnector, SapoConnector
from datamate.ingestion.queue import AsyncIngestQueue, AsyncJobMeta


class ConnectorManager:
    """Workspace-scoped connector CRUD, manual/scheduled live sync into AsyncIngestQueue."""

    def __init__(
        self,
        db_path: Path,
        queue: AsyncIngestQueue,
        *,
        connectors: dict[ConnectorKind, DataConnector] | None = None,
        secret_box: SecretBox | None = None,
    ) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.queue = queue
        self._secret_box = secret_box or load_or_create_secret_box(db_path.parent)
        self._connectors: dict[str, DataConnector] = dict(
            connectors
            or {
                "google_sheets": GoogleSheetsConnector(),
                "kiotviet": KiotVietConnector(),
                "sapo": SapoConnector(),
            }
        )
        self._logger = get_logger("datamate.ingestion.connectors")
        self._stop_event = threading.Event()
        self._scheduler_thread: threading.Thread | None = None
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
                CREATE TABLE IF NOT EXISTS workspace_connectors (
                    connector_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    config_json TEXT NOT NULL,
                    sync_interval_minutes INTEGER NOT NULL DEFAULT 0,
                    ingest_mode TEXT NOT NULL DEFAULT 'full_replace',
                    enabled INTEGER NOT NULL DEFAULT 1,
                    last_sync_at TEXT,
                    last_sync_status TEXT,
                    last_sync_job_id TEXT,
                    last_sync_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_conn_ws ON workspace_connectors (workspace_id, created_at DESC);
                """
            )

    def create_connector(
        self,
        *,
        workspace_id: str,
        name: str,
        kind: ConnectorKind,
        config: dict[str, Any],
        sync_interval_minutes: int = 0,
        ingest_mode: str = "full_replace",
    ) -> ConnectorConfig:
        impl = self._connectors.get(kind)
        if impl is None:
            raise ValueError(f"Unsupported connector kind: {kind!r}")
        validated_cfg = impl.validate_config(config)
        encrypted_cfg = self._secret_box.encrypt_config(validated_cfg)
        now = utc_now_iso()
        cid = f"conn_{uuid.uuid4().hex[:10]}"
        rec = ConnectorConfig(
            connector_id=cid,
            workspace_id=workspace_id,
            name=name.strip() or f"{kind}_{cid[-4:]}",
            kind=kind,
            config=validated_cfg,
            sync_interval_minutes=max(0, int(sync_interval_minutes)),
            ingest_mode=ingest_mode,
            enabled=True,
            created_at=now,
            updated_at=now,
        )
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO workspace_connectors (
                    connector_id, workspace_id, name, kind, config_json,
                    sync_interval_minutes, ingest_mode, enabled, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    rec.connector_id,
                    rec.workspace_id,
                    rec.name,
                    rec.kind,
                    json.dumps(encrypted_cfg, ensure_ascii=False),
                    rec.sync_interval_minutes,
                    rec.ingest_mode,
                    now,
                    now,
                ),
            )
        return rec

    def list_connectors(self, workspace_id: str) -> list[ConnectorConfig]:
        with self._connect() as con:
            rows = con.execute(
                "SELECT * FROM workspace_connectors WHERE workspace_id = ? ORDER BY created_at DESC",
                (workspace_id,),
            ).fetchall()
        return [self._row_to_config(r) for r in rows]

    def get_connector(self, workspace_id: str, connector_id: str) -> ConnectorConfig | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT * FROM workspace_connectors WHERE workspace_id = ? AND connector_id = ?",
                (workspace_id, connector_id),
            ).fetchone()
        return self._row_to_config(row) if row else None

    def delete_connector(self, workspace_id: str, connector_id: str) -> bool:
        with self._connect() as con:
            cur = con.execute(
                "DELETE FROM workspace_connectors WHERE workspace_id = ? AND connector_id = ?",
                (workspace_id, connector_id),
            )
            return cur.rowcount > 0

    def trigger_sync(
        self,
        *,
        workspace_id: str,
        connector_id: str,
        confirm_data_reduction: bool = True,
    ) -> AsyncJobMeta:
        """Fetch live dataset from connector and push immediately into AsyncIngestQueue."""
        rec = self.get_connector(workspace_id, connector_id)
        if rec is None:
            raise KeyError(f"Connector '{connector_id}' không tồn tại trong workspace '{workspace_id}'.")
        impl = self._connectors.get(rec.kind)
        if impl is None:
            raise ValueError(f"Unsupported connector kind: {rec.kind!r}")

        try:
            decrypted_cfg = self._secret_box.decrypt_config(rec.config)
            dataset = impl.fetch(decrypted_cfg)
        except Exception as exc:
            self._update_sync_status(
                connector_id=connector_id,
                status="FAILED",
                job_id=None,
                error=str(exc)[:500],
            )
            raise

        def _on_done(meta: AsyncJobMeta) -> None:
            self._update_sync_status(
                connector_id=connector_id,
                status=meta.state,
                job_id=meta.job_id,
                error=meta.error_message,
            )

        job = self.queue.submit_files(
            workspace_id=workspace_id,
            file_payloads=dataset.files,
            source_type=rec.kind,
            source_label=dataset.source_summary or rec.name,
            ingest_mode=rec.ingest_mode,
            confirm_data_reduction=confirm_data_reduction,
            on_complete=_on_done,
        )
        self._update_sync_status(
            connector_id=connector_id,
            status="QUEUED",
            job_id=job.job_id,
            error=None,
        )
        return job

    def _update_sync_status(
        self,
        *,
        connector_id: str,
        status: str,
        job_id: str | None,
        error: str | None,
    ) -> None:
        now = utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                UPDATE workspace_connectors
                SET last_sync_at = ?, last_sync_status = ?,
                    last_sync_job_id = COALESCE(?, last_sync_job_id),
                    last_sync_error = ?, updated_at = ?
                WHERE connector_id = ?
                """,
                (now, status, job_id, error, now, connector_id),
            )

    def start_background_scheduler(self, *, poll_seconds: float = 60.0) -> None:
        if self._scheduler_thread is not None and self._scheduler_thread.is_alive():
            return
        self._stop_event.clear()
        self._scheduler_thread = threading.Thread(
            target=self._scheduler_loop,
            args=(poll_seconds,),
            name="dm-connector-scheduler",
            daemon=True,
        )
        self._scheduler_thread.start()

    def stop_background_scheduler(self) -> None:
        self._stop_event.set()

    def _scheduler_loop(self, poll_seconds: float) -> None:
        while not self._stop_event.wait(poll_seconds):
            try:
                now = datetime.now(timezone.utc)
                with self._connect() as con:
                    rows = con.execute(
                        "SELECT * FROM workspace_connectors WHERE enabled = 1 AND sync_interval_minutes > 0"
                    ).fetchall()
                for r in rows:
                    rec = self._row_to_config(r)
                    due = False
                    if not rec.last_sync_at:
                        due = True
                    else:
                        try:
                            prev = datetime.fromisoformat(rec.last_sync_at)
                            if (now - prev).total_seconds() >= rec.sync_interval_minutes * 60:
                                due = True
                        except Exception:
                            due = True
                    if due and rec.last_sync_status != "QUEUED":
                        try:
                            self.trigger_sync(workspace_id=rec.workspace_id, connector_id=rec.connector_id)
                        except Exception as exc:
                            self._logger.warning(
                                "scheduled_sync_failed",
                                connector_id=rec.connector_id,
                                workspace_id=rec.workspace_id,
                                error=str(exc)[:300],
                            )
            except Exception:
                pass

    @staticmethod
    def _row_to_config(r: sqlite3.Row) -> ConnectorConfig:
        return ConnectorConfig(
            connector_id=str(r["connector_id"]),
            workspace_id=str(r["workspace_id"]),
            name=str(r["name"]),
            kind=str(r["kind"]),  # type: ignore[arg-type]
            config=json.loads(r["config_json"] or "{}"),
            sync_interval_minutes=int(r["sync_interval_minutes"] or 0),
            ingest_mode=str(r["ingest_mode"] or "full_replace"),
            enabled=bool(r["enabled"]),
            last_sync_at=r["last_sync_at"],
            last_sync_status=r["last_sync_status"],
            last_sync_job_id=r["last_sync_job_id"],
            last_sync_error=r["last_sync_error"],
            created_at=str(r["created_at"]),
            updated_at=str(r["updated_at"]),
        )
