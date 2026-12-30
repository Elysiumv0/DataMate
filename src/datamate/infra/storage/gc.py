"""WAP Snapshot Retention & Garbage Collection (prevents unbounded disk/S3 growth in production).

Safety invariants:
- NEVER deletes the workspace's active snapshot (`active_snapshot_id`).
- Preserves the newest `keep_recent` snapshots for instant rollback.
- Preserves any Parquet/Bronze files still referenced by a retained snapshot (important for
  multi-table carry-forward where a newer snapshot reuses an unchanged table's Silver Parquet!).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from datamate.core.contracts.data import SnapshotManifest
from datamate.infra.storage.catalog_store import CatalogStore
from datamate.infra.storage.object_store import ObjectStore


@dataclass
class GCReport:
    workspace_id: str
    snapshots_scanned: int = 0
    snapshots_retained: int = 0
    snapshots_pruned: int = 0
    objects_deleted: int = 0
    bytes_reclaimed: int = 0
    pruned_snapshot_ids: list[str] = field(default_factory=list)


def _collect_manifest_keys(manifest: SnapshotManifest) -> set[str]:
    keys: set[str] = set()
    for b in manifest.bronze_files:
        if b.object_key:
            keys.add(b.object_key)
    for t in manifest.silver_tables:
        if t.parquet_object_key:
            keys.add(t.parquet_object_key)
        if t.quarantine_object_key:
            keys.add(t.quarantine_object_key)
    if manifest.gold_duckdb_key:
        keys.add(manifest.gold_duckdb_key)
    if manifest.semantic_model_key:
        keys.add(manifest.semantic_model_key)
    if manifest.readme_object_key:
        keys.add(manifest.readme_object_key)
    for rk in (manifest.role_duckdb_keys or {}).values():
        if rk:
            keys.add(rk)
    return keys


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def prune_workspace_snapshots(
    *,
    workspace_id: str,
    catalog_store: CatalogStore,
    object_store: ObjectStore,
    keep_recent: int = 5,
    max_age_days: int | None = None,
    dry_run: bool = False,
) -> GCReport:
    """Safely prune expired inactive snapshots while preserving active, recent, and carry-forward artifacts."""
    report = GCReport(workspace_id=workspace_id)
    active = catalog_store.get_active_snapshot(workspace_id)
    active_id = str(active["snapshot_id"]) if active else None

    snaps = catalog_store.list_snapshots(workspace_id, limit=200)
    report.snapshots_scanned = len(snaps)
    if not snaps:
        return report

    cutoff = (
        datetime.now(timezone.utc) - timedelta(days=max_age_days)
        if max_age_days is not None
        else None
    )

    retained_snaps: list[dict[str, Any]] = []
    candidate_prunes: list[dict[str, Any]] = []

    # list_snapshots returns newest-first
    for idx, s in enumerate(snaps):
        sid = str(s["snapshot_id"])
        if sid == active_id or idx < max(1, keep_recent):
            retained_snaps.append(s)
            continue
        if cutoff is not None:
            created = _parse_iso(str(s.get("created_at") or ""))
            if created is not None and created > cutoff:
                retained_snaps.append(s)
                continue
        candidate_prunes.append(s)

    report.snapshots_retained = len(retained_snaps)
    if not candidate_prunes:
        return report

    # Collect EVERY object key referenced by ANY retained snapshot (critical for carry-forward!)
    protected_keys: set[str] = set()
    for s in retained_snaps:
        try:
            man = SnapshotManifest.model_validate(s["manifest"])
            protected_keys |= _collect_manifest_keys(man)
        except Exception:
            pass

    for s in candidate_prunes:
        sid = str(s["snapshot_id"])
        try:
            man = SnapshotManifest.model_validate(s["manifest"])
            cand_keys = _collect_manifest_keys(man)
        except Exception:
            continue

        deletable = sorted(k for k in cand_keys if k not in protected_keys)
        for key in deletable:
            if not object_store.exists(key):
                continue
            try:
                p = object_store.resolve_path(key)
                sz = p.stat().st_size if p.exists() else 0
            except Exception:
                sz = 0
            if not dry_run:
                object_store.delete_key(key)
            report.objects_deleted += 1
            report.bytes_reclaimed += sz

        report.snapshots_pruned += 1
        report.pruned_snapshot_ids.append(sid)

    return report
