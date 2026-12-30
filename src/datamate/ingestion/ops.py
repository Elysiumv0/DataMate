"""DE Operations: Bronze Backfill, Data Freshness SLA Monitoring, and Quarantine Row Inspector."""

from __future__ import annotations

import datetime as dt
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from datamate.core.contracts.data import DQReport, SnapshotManifest
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import WorkspaceRBACPolicy


@dataclass
class FreshnessSLAReport:
    workspace_id: str
    snapshot_id: str
    max_data_date: str | None
    reference_date: str
    staleness_days: int | None
    sla_threshold_days: int
    status: str  # "healthy" | "stale_warning" | "no_date_data"
    message: str


def backfill_workspace_from_bronze(
    *,
    pipeline: IngestPipeline,
    workspace_id: str,
    source_snapshot_id: str | None = None,
    rbac_policy: WorkspaceRBACPolicy | None = None,
) -> tuple[SnapshotManifest, DQReport]:
    """Re-run Silver -> DQ -> Gold -> Reconcile -> WAP Publish from immutable Bronze files (e.g. after parser upgrade)."""
    snap = (
        pipeline.catalog_store.get_snapshot(workspace_id, source_snapshot_id)
        if source_snapshot_id
        else pipeline.catalog_store.get_active_snapshot(workspace_id)
    )
    if snap is None:
        raise KeyError(f"No source snapshot found for Bronze backfill in workspace {workspace_id!r}")

    old_manifest = SnapshotManifest.model_validate(snap["manifest"])
    with tempfile.TemporaryDirectory(prefix="dm_backfill_") as td:
        tdp = Path(td)
        staged: list[tuple[str, Path]] = []
        for bf in old_manifest.bronze_files:
            raw_bytes = pipeline.object_store.get_bytes(bf.object_key)
            local_p = tdp / bf.original_filename
            local_p.write_bytes(raw_bytes)
            staged.append((bf.original_filename, local_p))
        return pipeline.ingest_files(
            workspace_id=workspace_id,
            input_files=staged,
            force_reingest=True,
            ingest_mode="full_replace",
            confirm_data_reduction=True,
            rbac_policy=rbac_policy,
        )


def check_data_freshness_sla(
    *,
    pipeline: IngestPipeline,
    workspace_id: str,
    reference_date: str | None = None,
    sla_threshold_days: int = 3,
) -> FreshnessSLAReport:
    """Evaluate Data Freshness SLA against the workspace's active published snapshot."""
    snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
    if snap is None:
        raise KeyError(f"No active published snapshot for workspace {workspace_id!r}")
    manifest = SnapshotManifest.model_validate(snap["manifest"])
    ref_str = reference_date or dt.date.today().isoformat()
    ref_dt = dt.date.fromisoformat(ref_str[:10])

    max_dates = [t.date_coverage_max for t in manifest.silver_tables if t.date_coverage_max]
    if not max_dates:
        return FreshnessSLAReport(
            workspace_id=workspace_id,
            snapshot_id=manifest.snapshot_id,
            max_data_date=None,
            reference_date=ref_str,
            staleness_days=None,
            sla_threshold_days=sla_threshold_days,
            status="no_date_data",
            message="Workspace has no date-typed tables to evaluate freshness SLA.",
        )

    latest_str = max(max_dates)[:10]
    latest_dt = dt.date.fromisoformat(latest_str)
    staleness = max(0, (ref_dt - latest_dt).days)
    is_stale = staleness > sla_threshold_days
    if is_stale:
        pipeline.metrics.inc("datamate_freshness_sla_breaches_total", labels={"workspace_id": workspace_id})
    return FreshnessSLAReport(
        workspace_id=workspace_id,
        snapshot_id=manifest.snapshot_id,
        max_data_date=latest_str,
        reference_date=ref_str,
        staleness_days=staleness,
        sla_threshold_days=sla_threshold_days,
        status="stale_warning" if is_stale else "healthy",
        message=(
            f"Data is {staleness} days behind {ref_str} (SLA={sla_threshold_days}d)"
            if is_stale
            else f"Freshness healthy ({staleness}d lag <= {sla_threshold_days}d SLA)"
        ),
    )


def inspect_quarantine_rows(
    *,
    pipeline: IngestPipeline,
    workspace_id: str,
    table_name: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Return quarantined dead-letter rows with reasons from the active snapshot for owner review."""
    snap = pipeline.catalog_store.get_active_snapshot(workspace_id)
    if snap is None:
        return []
    manifest = SnapshotManifest.model_validate(snap["manifest"])
    results: list[dict[str, Any]] = []
    con = duckdb.connect(":memory:")
    try:
        for tbl in manifest.silver_tables:
            if table_name and tbl.table_name != table_name:
                continue
            if not tbl.quarantine_object_key or tbl.quarantine_count == 0:
                continue
            q_path = pipeline.object_store.resolve_path(tbl.quarantine_object_key)
            cur = con.execute(
                "SELECT * FROM read_parquet(?) LIMIT ?", [str(q_path), int(limit)]
            )
            cols = [d[0] for d in (cur.description or [])]
            for row in cur.fetchall():
                rec = dict(zip(cols, row))
                rec["_dm_table"] = tbl.table_name
                results.append(rec)
                if len(results) >= limit:
                    return results
    finally:
        con.close()
    return results
