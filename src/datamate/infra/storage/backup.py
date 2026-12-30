"""Checksum-verified tenant Backup/Restore and Right-to-be-Forgotten Workspace Purge."""

from __future__ import annotations

import hashlib
import io
import json
import tarfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.storage.catalog_store import CatalogStore
from datamate.infra.storage.object_store import ObjectStore


def purge_workspace_data(
    *,
    workspace_id: str,
    object_store: ObjectStore,
    catalog_store: CatalogStore,
    memory_store: AgentMemoryStore | None = None,
) -> dict[str, Any]:
    """Permanently purge all objects (Bronze/Silver/Quarantine/Gold), catalog, and memory for a tenant."""
    deleted_objects = object_store.delete_prefix(f"workspaces/{workspace_id}")
    catalog_deleted = catalog_store.delete_workspace(workspace_id)
    memory_deleted = memory_store.delete_workspace(workspace_id) if memory_store is not None else {}
    return {
        "workspace_id": workspace_id,
        "deleted_objects": deleted_objects,
        "catalog_deleted": catalog_deleted,
        "memory_deleted": memory_deleted,
    }


def export_workspace_backup(
    *,
    workspace_id: str,
    object_store: ObjectStore,
    catalog_store: CatalogStore,
    output_tar_gz: Path,
    memory_store: AgentMemoryStore | None = None,
) -> dict[str, Any]:
    """Create a portable, SHA-256-verified `.tar.gz` backup bundle for one workspace."""
    output_tar_gz.parent.mkdir(parents=True, exist_ok=True)
    prefix = f"workspaces/{workspace_id}"
    keys = object_store.list_prefix(prefix)
    snapshots = catalog_store.list_snapshots(workspace_id, limit=100)
    active = catalog_store.get_active_snapshot(workspace_id)
    profile = memory_store.get_profile(workspace_id) if memory_store is not None else None
    trusted_assets = (
        [a.model_dump() for a in memory_store.find_trusted_assets(workspace_id)]
        if memory_store is not None
        else []
    )

    checksums: dict[str, str] = {}
    with tarfile.open(output_tar_gz, "w:gz") as tf:
        for key in keys:
            data = object_store.get_bytes(key)
            checksums[key] = hashlib.sha256(data).hexdigest()
            info = tarfile.TarInfo(name=f"objects/{key}")
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))

        meta = {
            "backup_version": "dm-backup-v1",
            "workspace_id": workspace_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "active_snapshot_id": active["snapshot_id"] if active else None,
            "snapshots": snapshots,
            "profile": profile.model_dump() if profile else None,
            "trusted_assets": trusted_assets,
            "object_checksums": checksums,
        }
        meta_bytes = json.dumps(meta, ensure_ascii=False, indent=2).encode("utf-8")
        meta_info = tarfile.TarInfo(name="backup_manifest.json")
        meta_info.size = len(meta_bytes)
        tf.addfile(meta_info, io.BytesIO(meta_bytes))

    return {
        "workspace_id": workspace_id,
        "backup_path": str(output_tar_gz),
        "object_count": len(keys),
        "snapshot_count": len(snapshots),
        "active_snapshot_id": active["snapshot_id"] if active else None,
    }


def restore_workspace_backup(
    *,
    backup_tar_gz: Path,
    object_store: ObjectStore,
    catalog_store: CatalogStore,
    memory_store: AgentMemoryStore | None = None,
) -> dict[str, Any]:
    """Restore a workspace from `.tar.gz`, verifying SHA-256 of every object before flipping active pointer."""
    from datamate.infra.memory.store import TrustedAsset, WorkspaceProfile

    with tarfile.open(backup_tar_gz, "r:gz") as tf:
        manifest_member = tf.extractfile("backup_manifest.json")
        if manifest_member is None:
            raise ValueError("Invalid backup bundle: missing backup_manifest.json")
        meta = json.loads(manifest_member.read().decode("utf-8"))
        workspace_id = str(meta["workspace_id"])
        expected_checksums: dict[str, str] = meta.get("object_checksums") or {}

        restored_objects = 0
        for key, expected_sha in expected_checksums.items():
            member_name = f"objects/{key}"
            fobj = tf.extractfile(member_name)
            if fobj is None:
                raise ValueError(f"Corrupted backup: missing object {key!r}")
            raw = fobj.read()
            actual_sha = hashlib.sha256(raw).hexdigest()
            if actual_sha != expected_sha:
                raise ValueError(
                    f"Checksum mismatch for {key!r}: expected {expected_sha}, got {actual_sha}"
                )
            object_store.put_bytes(key, raw)
            restored_objects += 1

    # Restore catalog snapshots (oldest first) and re-publish active pointer atomically
    snapshots = list(reversed(meta.get("snapshots") or []))
    for snap in snapshots:
        catalog_store.save_snapshot(
            snapshot_id=snap["snapshot_id"],
            workspace_id=workspace_id,
            idempotency_key=snap["idempotency_key"],
            parser_version=snap["parser_version"],
            schema_hash=snap["schema_hash"],
            manifest=snap["manifest"],
            dq_report=snap["dq_report"],
            publish_status=snap.get("publish_status", "staging"),
        )

    active_id = meta.get("active_snapshot_id")
    if active_id:
        catalog_store.publish_snapshot(workspace_id, active_id, reason="backup_restore")

    if memory_store is not None:
        if meta.get("profile"):
            memory_store.save_profile(WorkspaceProfile.model_validate(meta["profile"]))
        for raw_asset in meta.get("trusted_assets") or []:
            memory_store.save_trusted_asset(TrustedAsset.model_validate(raw_asset))

    return {
        "workspace_id": workspace_id,
        "restored_objects": restored_objects,
        "restored_snapshots": len(snapshots),
        "active_snapshot_id": active_id,
    }
