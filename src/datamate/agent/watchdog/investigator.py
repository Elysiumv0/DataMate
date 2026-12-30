"""Autonomous Proactive Watchdog Agent: Statistical Scan -> Multi-Step Root-Cause Investigation -> Persistence."""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Literal

from pydantic import BaseModel, Field

from datamate.agent.orchestrator.fsm import DataMateAgent
from datamate.agent.watchdog.scanner import AnomalySignal, scan_workspace_anomalies
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.security import Principal
from datamate.infra.storage.catalog_store import CatalogStore
from datamate.infra.storage.object_store import ObjectStore


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _rls_fingerprint(row_filters: dict[str, list[str]]) -> str:
    if not row_filters:
        return "all"
    raw = json.dumps({k: sorted(v) for k, v in sorted(row_filters.items())}, ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


class WatchdogInsight(BaseModel):
    insight_id: str = Field(default_factory=lambda: f"ins_{uuid.uuid4().hex[:10]}")
    signal_type: str
    severity: Literal["high", "medium", "info"] = "medium"
    table_name: str
    title: str
    metric_summary: str
    verified_sql: str | None = None
    chart_title: str = ""
    chart_type: Literal["bar", "line", "table"] = "bar"
    chart_rows: list[dict[str, Any]] = Field(default_factory=list)
    # Populated when deep_investigate runs the multi-step DataMateAgent + Claim-Level Verifier
    investigated: bool = False
    grounded_verified: bool = True
    root_cause_summary: str | None = None
    findings: list[dict[str, Any]] = Field(default_factory=list)
    recommendations: list[dict[str, Any]] = Field(default_factory=list)
    investigation_sql: str | None = None
    investigation_trace_id: str | None = None
    investigation_llm_calls: int = 0
    investigation_ms: float | None = None
    investigation_error: str | None = None


class WatchdogRunReport(BaseModel):
    run_id: str = Field(default_factory=lambda: f"wrun_{uuid.uuid4().hex[:10]}")
    workspace_id: str
    snapshot_id: str
    role_id: str
    rls_fingerprint: str = "all"
    mode: Literal["scan_only", "deep_investigate"] = "scan_only"
    signals_detected: int = 0
    signals_investigated: int = 0
    scan_ms: float = 0.0
    total_ms: float = 0.0
    insights: list[WatchdogInsight] = Field(default_factory=list)
    created_at: str = Field(default_factory=_utc_now_iso)


class WatchdogStore:
    """Tenant-, role-, and RLS-scoped SQLite WAL persistence for proactive Watchdog reports."""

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
                CREATE TABLE IF NOT EXISTS watchdog_runs (
                    run_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    snapshot_id TEXT NOT NULL,
                    role_id TEXT NOT NULL,
                    rls_fingerprint TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_wrun_scope
                    ON watchdog_runs (workspace_id, role_id, rls_fingerprint, created_at DESC);
                """
            )

    def save_run(self, report: WatchdogRunReport) -> None:
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO watchdog_runs (
                    run_id, workspace_id, snapshot_id, role_id, rls_fingerprint, mode, report_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report.run_id,
                    report.workspace_id,
                    report.snapshot_id,
                    report.role_id,
                    report.rls_fingerprint,
                    report.mode,
                    report.model_dump_json(),
                    report.created_at,
                ),
            )

    def get_latest_run(
        self,
        *,
        workspace_id: str,
        role_id: str,
        row_filters: dict[str, list[str]] | None = None,
    ) -> WatchdogRunReport | None:
        rls_fp = _rls_fingerprint(row_filters or {})
        with self._connect() as con:
            row = con.execute(
                """
                SELECT report_json FROM watchdog_runs
                WHERE workspace_id = ? AND role_id = ? AND rls_fingerprint = ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (workspace_id, role_id, rls_fp),
            ).fetchone()
        if row is None:
            return None
        return WatchdogRunReport.model_validate_json(row["report_json"])


class ProactiveWatchdogAgent:
    """Two-stage autonomous analyst:
      1. Fast deterministic DuckDB statistical scan (<500ms, 0 LLM) strictly within caller's RBAC+RLS.
      2. Optional multi-step DataMateAgent root-cause investigation + Claim-Level Verification on top signals.
    """

    def __init__(
        self,
        *,
        agent: DataMateAgent,
        store: WatchdogStore,
    ) -> None:
        self.agent = agent
        self.store = store

    def run(
        self,
        *,
        principal: Principal,
        catalog_store: CatalogStore,
        object_store: ObjectStore,
        mode: Literal["scan_only", "deep_investigate"] = "scan_only",
        max_signals: int = 6,
        max_investigations: int = 2,
        as_of_date: str | None = None,
    ) -> WatchdogRunReport:
        t0 = time.perf_counter()
        snap = catalog_store.get_active_snapshot(principal.workspace_id)
        if snap is None:
            raise KeyError(f"Workspace '{principal.workspace_id}' chưa có dữ liệu.")
        manifest = SnapshotManifest.model_validate(snap["manifest"])
        if manifest.role_duckdb_keys and principal.role_id in manifest.role_duckdb_keys:
            db_key = manifest.role_duckdb_keys[principal.role_id]
        elif principal.is_owner:
            db_key = manifest.gold_duckdb_key
        else:
            raise PermissionError(f"Role '{principal.role_id}' chưa có RBAC database trong snapshot hiện tại.")
        db_path = object_store.resolve_path(db_key)

        # Stage 1: Deterministic Statistical Scan (<500ms, 0 LLM)
        signals, scan_ms = scan_workspace_anomalies(
            db_path=db_path,
            row_filters=(principal.row_filters or None),
            max_signals=max_signals,
        )

        # Infer reasonable as_of_date from workspace max date if caller didn't pass one
        eff_as_of = as_of_date
        if not eff_as_of:
            max_dates = [t.date_coverage_max for t in manifest.silver_tables if t.date_coverage_max]
            eff_as_of = max(max_dates)[:10] if max_dates else dt.date.today().isoformat()

        insights: list[WatchdogInsight] = []
        investigated_cnt = 0
        for idx, sig in enumerate(signals):
            ins = WatchdogInsight(
                signal_type=sig.signal_type,
                severity=sig.severity,
                table_name=sig.table_name,
                title=sig.title,
                metric_summary=sig.metric_summary,
                verified_sql=sig.verified_sql if principal.ui_can_view_sql else None,
                chart_title=sig.chart_title,
                chart_type=sig.chart_type,
                chart_rows=sig.chart_rows,
            )

            # Stage 2: Autonomous Multi-Step Root-Cause Investigation on top signals
            if mode == "deep_investigate" and idx < max_investigations:
                inv_t0 = time.perf_counter()
                try:
                    resp, trace = self.agent.answer_for_workspace(
                        principal=principal,
                        question=sig.investigation_question,
                        as_of_date=eff_as_of,
                        catalog_store=catalog_store,
                        object_store=object_store,
                    )
                    inv_ms = round((time.perf_counter() - inv_t0) * 1000, 1)
                    if resp.status.value == "answered":
                        investigated_cnt += 1
                        ins.investigated = True
                        ins.grounded_verified = True
                        ins.investigation_trace_id = trace.trace_id
                        ins.investigation_llm_calls = trace.llm_calls
                        ins.investigation_ms = inv_ms
                        if principal.ui_can_view_sql and resp.evidence:
                            ins.investigation_sql = resp.evidence.code
                        if resp.analysis is not None:
                            ins.root_cause_summary = resp.analysis.executive_summary
                            ins.findings = [f.model_dump() for f in (resp.analysis.findings or [])[:4]]
                            ins.recommendations = [r.model_dump() for r in (resp.analysis.recommendations or [])[:3]]
                        elif resp.answer is not None:
                            ins.root_cause_summary = resp.answer.formatted or str(resp.answer.value)
                    else:
                        ins.investigation_error = resp.abstain_reason or f"status={resp.status.value}"
                except Exception as exc:
                    # Graceful degradation: keep deterministic Stage-1 signal intact and record error
                    ins.investigated = False
                    ins.investigation_error = f"{type(exc).__name__}: {str(exc)[:200]}"
            insights.append(ins)

        report = WatchdogRunReport(
            workspace_id=principal.workspace_id,
            snapshot_id=manifest.snapshot_id,
            role_id=principal.role_id,
            rls_fingerprint=_rls_fingerprint(principal.row_filters),
            mode=mode,
            signals_detected=len(signals),
            signals_investigated=investigated_cnt,
            scan_ms=scan_ms,
            total_ms=round((time.perf_counter() - t0) * 1000, 1),
            insights=insights,
        )
        self.store.save_run(report)
        return report
