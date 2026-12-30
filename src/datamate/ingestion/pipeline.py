"""Idempotent State-Machine Medallion Ingest Orchestrator (Bronze -> Silver -> DQ -> Gold)."""

from __future__ import annotations

import hashlib
import json
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from datamate.core.config import DataMateConfig
from datamate.core.contracts.data import (
    BronzeFileAsset,
    DQReport,
    PipelineState,
    SilverTableArtifact,
    SnapshotManifest,
)
from datamate.ingestion.dq import evaluate_dq
from datamate.ingestion.gold import materialize_gold_duckdb
from datamate.ingestion.merge import (
    DataReductionConfirmationRequired,
    MergeResult,
    TableIngestPreview,
    UnsupportedUpsertError,
    auto_detect_business_keys,
    merge_silver_parquet_tables,
    preview_table_ingest,
)
from datamate.ingestion.rbac import (
    ColumnClassification,
    WorkspaceRBACPolicy,
    materialize_role_gold_databases,
    suggest_unreviewed_classifications,
)
from datamate.ingestion.readers import IngestSecurityError, RawTablePart, read_source_file
from datamate.ingestion.reconcile import ReconciliationError, reconcile_silver_and_gold
from datamate.ingestion.silver import coalesce_raw_parts, transform_group_to_silver
from datamate.infra.observability.logging import bind_trace_context, get_logger
from datamate.infra.observability.metrics import MetricsRegistry, get_metrics
from datamate.infra.storage.catalog_store import CatalogStore, SQLiteCatalogStore
from datamate.infra.storage.object_store import LocalObjectStore, ObjectStore

_TABULAR_EXTS = {".csv", ".xlsx", ".sqlite", ".db", ".sqlite3"}
_DOC_EXTS = {".md", ".txt"}


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _compute_idempotency_key(
    workspace_id: str, file_hashes: list[tuple[str, str]], parser_version: str
) -> str:
    payload = json.dumps(
        {
            "workspace_id": workspace_id,
            "parser_version": parser_version,
            "files": sorted(file_hashes),
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


class IngestPipeline:
    """Production Medallion DE pipeline with idempotency, observability, DQ gates, and lineage."""

    def __init__(
        self,
        config: DataMateConfig | None = None,
        object_store: ObjectStore | None = None,
        catalog_store: CatalogStore | None = None,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self.config = config or DataMateConfig()
        self.object_store = object_store or LocalObjectStore(self.config.object_store_root)
        self.catalog_store = catalog_store or SQLiteCatalogStore(self.config.catalog_db_path)
        self.metrics = metrics or get_metrics()
        self.logger = get_logger("datamate.de.pipeline")

    def ingest_files(
        self,
        *,
        workspace_id: str,
        input_files: list[tuple[str, Path]],
        trace_id: str | None = None,
        job_id: str | None = None,
        force_reingest: bool = False,
        ingest_mode: str = "full_replace",
        confirm_data_reduction: bool = False,
        primary_keys: dict[str, list[str]] | None = None,
        order_keys: dict[str, str] | None = None,
        version_columns: dict[str, str] | None = None,
        rbac_policy: WorkspaceRBACPolicy | None = None,
    ) -> tuple[SnapshotManifest, DQReport]:
        """Run full Bronze -> Silver (+Merge) -> DQ -> Gold (+RBAC) -> Reconcile -> Atomic Publish (WAP)."""
        t0 = time.perf_counter()
        job_id = job_id or f"job_{uuid.uuid4().hex[:12]}"

        # Persist or restore workspace's active RBAC policy so re-ingest via API never drops role DBs!
        rbac_policy_key = f"workspaces/{workspace_id}/rbac/active_policy.json"
        if rbac_policy is not None:
            self.object_store.put_bytes(
                rbac_policy_key,
                rbac_policy.model_dump_json(indent=2).encode("utf-8"),
            )
        elif self.object_store.exists(rbac_policy_key):
            rbac_policy = WorkspaceRBACPolicy.model_validate_json(
                self.object_store.get_bytes(rbac_policy_key).decode("utf-8")
            )

        with bind_trace_context(workspace_id=workspace_id, trace_id=trace_id, job_id=job_id) as tid:
            # 1. Pre-hash inputs to compute deterministic idempotency key
            file_records: list[tuple[str, Path, str, int]] = []
            for orig_name, path in sorted(input_files, key=lambda x: x[0]):
                if not path.is_file():
                    continue
                digest = _sha256_file(path)
                file_records.append((orig_name, path, digest, path.stat().st_size))

            policy_sig = rbac_policy.policy_version if rbac_policy is not None else "no_rbac"
            idem_key = _compute_idempotency_key(
                workspace_id,
                [(name, dig) for name, _, dig, _ in file_records],
                f"{self.config.parser_version}|{ingest_mode}|{policy_sig}",
            )

            # Check idempotency cache before allocating a new snapshot
            if not force_reingest and ingest_mode == "full_replace":
                existing = self.catalog_store.find_snapshot_by_idempotency(workspace_id, idem_key)
                if existing is not None:
                    self.metrics.inc("datamate_ingest_jobs_total", labels={"status": "idempotent_hit"})
                    self.logger.info(
                        "ingest_idempotent_hit",
                        snapshot_id=existing["snapshot_id"],
                        idempotency_key=idem_key,
                    )
                    manifest = SnapshotManifest.model_validate(existing["manifest"])
                    manifest.reused_from_idempotency = True
                    dq = DQReport.model_validate(existing["dq_report"])
                    return manifest, dq

            snapshot_id = f"snap_{uuid.uuid4().hex[:12]}"
            if self.catalog_store.get_job(workspace_id, job_id) is None:
                self.catalog_store.create_job(
                    job_id=job_id,
                    workspace_id=workspace_id,
                    idempotency_key=idem_key,
                    trace_id=tid,
                    parser_version=self.config.parser_version,
                )
            previous_snapshot = (
                self.catalog_store.get_active_snapshot(workspace_id)
                or self.catalog_store.get_latest_snapshot(workspace_id)
            )
            previous_manifest = previous_snapshot["manifest"] if previous_snapshot else None

            try:
                # STAGE: VALIDATING & BRONZE_STORED
                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.VALIDATING.value, snapshot_id=snapshot_id
                )
                bronze_assets: list[BronzeFileAsset] = []
                readme_key: str | None = None

                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "bronze"}):
                    for orig_name, path, _, size_bytes in file_records:
                        if size_bytes > self.config.limits.max_file_size_bytes:
                            raise IngestSecurityError(
                                f"File '{orig_name}' ({size_bytes}B) exceeds max_file_size_bytes"
                            )
                        ext = Path(orig_name).suffix.lower()
                        if ext in _TABULAR_EXTS:
                            kind = ext.lstrip(".")
                            if kind in ("db", "sqlite3"):
                                kind = "sqlite"
                        elif ext in _DOC_EXTS:
                            kind = "doc"
                        else:
                            continue

                        safe_rel = Path(orig_name).name
                        bronze_key = f"workspaces/{workspace_id}/bronze/{snapshot_id}/{safe_rel}"
                        sha = self.object_store.put_file(bronze_key, path)
                        bronze_assets.append(
                            BronzeFileAsset(
                                original_filename=safe_rel,
                                extension=ext,
                                size_bytes=size_bytes,
                                sha256=sha,
                                object_key=bronze_key,
                                source_kind=kind,
                            )
                        )
                        if safe_rel.lower() == "readme.md":
                            readme_key = bronze_key

                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.BRONZE_STORED.value
                )
                self.logger.info(
                    "bronze_stored",
                    snapshot_id=snapshot_id,
                    file_count=len(bronze_assets),
                )

                # STAGE: SILVER_PARSED (Read -> Coalesce -> Clean/Type/Quarantine -> Parquet)
                raw_parts: list[RawTablePart] = []
                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "read"}):
                    for asset in bronze_assets:
                        if asset.source_kind == "doc":
                            continue
                        local_bronze = self.object_store.resolve_path(asset.object_key)
                        parts = read_source_file(
                            local_bronze, asset.original_filename, self.config.limits
                        )
                        raw_parts.extend(parts)

                logical_groups = coalesce_raw_parts(raw_parts)
                silver_tables: list[SilverTableArtifact] = []

                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "silver"}):
                    for grp in logical_groups:
                        artifact = transform_group_to_silver(
                            group=grp,
                            workspace_id=workspace_id,
                            snapshot_id=snapshot_id,
                            object_store=self.object_store,
                        )
                        silver_tables.append(artifact)
                        rc = artifact.row_conservation
                        self.metrics.inc("datamate_rows_processed_total", rc.bronze_raw_rows, {"tier": "bronze"})
                        self.metrics.inc("datamate_rows_processed_total", rc.silver_valid_rows, {"tier": "silver"})
                        self.metrics.inc("datamate_rows_processed_total", rc.quarantined_rows, {"tier": "quarantine"})
                        self.metrics.inc("datamate_rows_processed_total", rc.subtotal_rows_dropped, {"tier": "dropped_subtotal"})
                        self.metrics.inc("datamate_rows_processed_total", rc.blank_rows_dropped, {"tier": "dropped_blank"})

                # STAGE: IMPACT PREVIEW & INCREMENTAL MERGE (when previous active snapshot exists)
                merge_results: dict[str, MergeResult] = {}
                if previous_manifest is not None:
                    prev_tables = {
                        t["table_name"]: t for t in (previous_manifest.get("silver_tables") or [])
                    }
                    updated_silver: list[SilverTableArtifact] = []
                    incoming_table_names: set[str] = set()
                    for tbl in silver_tables:
                        incoming_table_names.add(tbl.table_name)
                        prev_t = prev_tables.get(tbl.table_name)
                        if prev_t is None:
                            updated_silver.append(tbl)
                            continue
                        prev_pq = self.object_store.resolve_path(prev_t["parquet_object_key"])
                        inc_pq = self.object_store.resolve_path(tbl.parquet_object_key)
                        pk_cols = (primary_keys or {}).get(tbl.table_name)
                        ok_col = (order_keys or {}).get(tbl.table_name)
                        ver_col = (version_columns or {}).get(tbl.table_name)

                        # Empirically auto-detect stable business keys in smart HTTP/UI modes ("auto" / "upsert");
                        # explicit "row_upsert" / "order_group_replace" remain strict and require caller-supplied keys.
                        if not pk_cols and not ok_col and ingest_mode in ("auto", "upsert"):
                            det_pk, det_ok = auto_detect_business_keys(prev_pq, inc_pq)
                            pk_cols = det_pk
                            ok_col = det_ok

                        # Normalize API alias "upsert" -> "row_upsert" or "order_group_replace"
                        req_mode: str | None
                        if ingest_mode == "auto":
                            req_mode = None
                        elif ingest_mode == "upsert":
                            if pk_cols:
                                req_mode = "row_upsert"
                            elif ok_col:
                                req_mode = "order_group_replace"
                            else:
                                raise UnsupportedUpsertError(
                                    f"Bảng '{tbl.table_name}' không có khóa duy nhất (PK) hoặc khóa đơn ổn định để chạy upsert."
                                )
                        else:
                            req_mode = ingest_mode

                        preview: TableIngestPreview = preview_table_ingest(
                            table_name=tbl.table_name,
                            prior_parquet_path=prev_pq,
                            incoming_parquet_path=inc_pq,
                            primary_key_cols=pk_cols,
                            order_key_col=ok_col,
                            version_column=ver_col,
                            prior_date_min=prev_t.get("date_coverage_min"),
                            prior_date_max=prev_t.get("date_coverage_max"),
                            incoming_date_min=tbl.date_coverage_min,
                            incoming_date_max=tbl.date_coverage_max,
                            requested_mode=req_mode,
                        )
                        effective_mode = preview.recommended_mode if req_mode is None else req_mode

                        if preview.requires_confirmation and not confirm_data_reduction:
                            raise DataReductionConfirmationRequired(
                                f"Xác nhận giảm dữ liệu cho '{tbl.table_name}' (mode={effective_mode}): "
                                f"trước={preview.prior_rows} dòng, dự kiến={preview.projected_merged_rows} dòng "
                                f"(+{preview.will_insert} / ~{preview.will_update} / -{preview.will_delete}). "
                                f"Truyền confirm_data_reduction=True để xác nhận."
                            )

                        if effective_mode in ("row_upsert", "order_group_replace"):
                            with tempfile.TemporaryDirectory(prefix="dm_merge_") as mtd:
                                merged_pq = Path(mtd) / f"{tbl.table_name}.parquet"
                                mres = merge_silver_parquet_tables(
                                    table_name=tbl.table_name,
                                    prior_parquet_path=prev_pq,
                                    incoming_parquet_path=inc_pq,
                                    output_parquet_path=merged_pq,
                                    primary_key_cols=(pk_cols if effective_mode == "row_upsert" else None),
                                    order_key_col=(ok_col if effective_mode == "order_group_replace" else None),
                                    version_column=ver_col,
                                )
                                merged_key = (
                                    f"workspaces/{workspace_id}/silver/{snapshot_id}/{tbl.table_name}.parquet"
                                )
                                self.object_store.put_file(merged_key, merged_pq)
                                merge_results[tbl.table_name] = mres
                                self.metrics.inc("datamate_merge_rows_total", mres.inserted_rows, {"op": "inserted"})
                                self.metrics.inc("datamate_merge_rows_total", mres.updated_rows, {"op": "updated"})
                                self.metrics.inc("datamate_merge_rows_total", mres.deleted_rows, {"op": "deleted"})
                                dmin = min(
                                    [d for d in (prev_t.get("date_coverage_min"), tbl.date_coverage_min) if d],
                                    default=None,
                                )
                                dmax = max(
                                    [d for d in (prev_t.get("date_coverage_max"), tbl.date_coverage_max) if d],
                                    default=None,
                                )
                                updated_silver.append(
                                    tbl.model_copy(
                                        update={
                                            "parquet_object_key": merged_key,
                                            "row_count": mres.merged_rows,
                                            "date_coverage_min": dmin,
                                            "date_coverage_max": dmax,
                                        }
                                    )
                                )
                        else:
                            updated_silver.append(tbl)

                    # Multi-table carry-forward: in incremental/auto modes, preserve untouched existing tables
                    # from the active snapshot when a partial batch or new table (e.g. inventory.csv) is uploaded.
                    if ingest_mode != "full_replace":
                        for prev_name, prev_t_dict in prev_tables.items():
                            if prev_name not in incoming_table_names:
                                updated_silver.append(SilverTableArtifact.model_validate(prev_t_dict))

                    silver_tables = updated_silver

                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.SILVER_PARSED.value
                )

                # STAGE: DQ_CHECKED
                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "dq"}):
                    dq_report = evaluate_dq(
                        snapshot_id=snapshot_id,
                        workspace_id=workspace_id,
                        silver_tables=silver_tables,
                        limits=self.config.limits,
                        previous_manifest=previous_manifest,
                    )
                    for alert in dq_report.alerts:
                        self.metrics.inc(
                            "datamate_dq_alerts_total",
                            labels={"severity": alert.severity, "code": alert.code},
                        )
                    for drift in dq_report.schema_drift:
                        self.metrics.inc(
                            "datamate_schema_drift_events_total",
                            labels={"drift_type": drift.drift_type},
                        )

                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.DQ_CHECKED.value
                )

                # STAGE: GOLD_MATERIALIZED (Owner DuckDB + Optional Physical Per-Role RBAC DBs + Approved Marts)
                role_db_keys: dict[str, str] = {}
                role_restricted_tbls: dict[str, set[str]] = {}
                role_restricted_cols: dict[str, dict[str, set[str]]] = {}
                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "gold"}):
                    gold_key, semantic_yaml_key, entity_count, semantic_model = materialize_gold_duckdb(
                        workspace_id=workspace_id,
                        snapshot_id=snapshot_id,
                        silver_tables=silver_tables,
                        object_store=self.object_store,
                    )
                    if rbac_policy is not None:
                        role_db_keys, role_restricted_tbls, role_restricted_cols = (
                            materialize_role_gold_databases(
                                workspace_id=workspace_id,
                                snapshot_id=snapshot_id,
                                owner_gold_duckdb_path=self.object_store.resolve_path(gold_key),
                                rbac_policy=rbac_policy,
                                object_store=self.object_store,
                            )
                        )
                    self.metrics.inc(
                        "datamate_semantic_relationships_total",
                        len(semantic_model.relationships),
                    )
                    self.metrics.inc(
                        "datamate_negative_guardrails_total",
                        len(semantic_model.negative_guardrails),
                    )

                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.GOLD_MATERIALIZED.value
                )

                # STAGE: PRE-PUBLISH RECONCILIATION GATE (Write-Audit-Publish)
                with self.metrics.timer("datamate_ingest_duration_seconds", labels={"stage": "reconcile"}):
                    role_paths = {
                        r: self.object_store.resolve_path(k) for r, k in role_db_keys.items()
                    }
                    recon = reconcile_silver_and_gold(
                        silver_tables=silver_tables,
                        object_store=self.object_store,
                        gold_duckdb_path=self.object_store.resolve_path(gold_key),
                        merge_results=merge_results or None,
                        role_db_paths=role_paths or None,
                        role_restricted_columns=role_restricted_cols or None,
                        role_restricted_tables=role_restricted_tbls or None,
                    )
                    if not recon.passed:
                        self.metrics.inc("datamate_reconciliation_failures_total")
                        raise ReconciliationError(
                            "Pre-publish reconciliation gate blocked publish: " + "; ".join(recon.failures)
                        )

                # Finalize Manifest + Save as Staging + Atomic Pointer Flip (WAP Publish)
                overall_schema_sig = json.dumps(
                    sorted((t.table_name, t.schema_hash) for t in silver_tables),
                    ensure_ascii=False,
                )
                overall_schema_hash = hashlib.sha256(overall_schema_sig.encode("utf-8")).hexdigest()[:16]
                elapsed = round(time.perf_counter() - t0, 4)

                manifest = SnapshotManifest(
                    snapshot_id=snapshot_id,
                    workspace_id=workspace_id,
                    idempotency_key=idem_key,
                    parser_version=self.config.parser_version,
                    trace_id=tid,
                    created_at=datetime.now(timezone.utc).isoformat(),
                    bronze_files=bronze_assets,
                    silver_tables=silver_tables,
                    gold_duckdb_key=gold_key,
                    role_duckdb_keys=role_db_keys,
                    rbac_policy_version=(rbac_policy.policy_version if rbac_policy is not None else None),
                    ingest_mode=ingest_mode,
                    reconciliation_passed=True,
                    semantic_model_key=semantic_yaml_key,
                    entity_index_count=entity_count,
                    relationship_count=len(semantic_model.relationships),
                    negative_guardrail_count=len(semantic_model.negative_guardrails),
                    readme_object_key=readme_key,
                    schema_hash=overall_schema_hash,
                    elapsed_seconds=elapsed,
                    reused_from_idempotency=False,
                )

                self.catalog_store.save_snapshot(
                    snapshot_id=snapshot_id,
                    workspace_id=workspace_id,
                    idempotency_key=idem_key,
                    parser_version=self.config.parser_version,
                    schema_hash=overall_schema_hash,
                    manifest=manifest.model_dump(),
                    dq_report=dq_report.model_dump(),
                    publish_status="staging",
                )
                self.catalog_store.publish_snapshot(
                    workspace_id, snapshot_id, reason="reconciliation_passed"
                )
                self.catalog_store.update_job_state(
                    job_id=job_id, state=PipelineState.READY.value, snapshot_id=snapshot_id
                )

                self.metrics.observe(
                    "datamate_ingest_duration_seconds", elapsed, labels={"stage": "total"}
                )
                self.metrics.inc("datamate_ingest_jobs_total", labels={"status": "ready"})
                self.logger.info(
                    "ingest_ready",
                    snapshot_id=snapshot_id,
                    tables=len(silver_tables),
                    silver_rows=dq_report.total_silver_rows,
                    quarantined_rows=dq_report.total_quarantined_rows,
                    entity_index_count=entity_count,
                    dq_status=dq_report.overall_status,
                    elapsed_seconds=elapsed,
                )
                return manifest, dq_report

            except Exception as exc:
                err_code = type(exc).__name__
                self.catalog_store.update_job_state(
                    job_id=job_id,
                    state=PipelineState.FAILED.value,
                    error_code=err_code,
                    error_message=str(exc)[:500],
                )
                self.metrics.inc("datamate_ingest_jobs_total", labels={"status": "failed"})
                self.logger.error("ingest_failed", error_code=err_code, error=str(exc))
                raise

    def rollback_workspace(
        self,
        *,
        workspace_id: str,
        target_snapshot_id: str | None = None,
        current_rbac_policy: WorkspaceRBACPolicy | None = None,
        reason: str = "manual_rollback",
    ) -> SnapshotManifest:
        """Roll back workspace data pointer WITHOUT ever restoring revoked RBAC permissions.

        Invariant: if `current_rbac_policy` is provided, all physical role DuckDBs for the target
        snapshot are REBUILT from its owner Gold DB under the CURRENT policy and reconciled BEFORE
        the active pointer is flipped back.
        """
        active = self.catalog_store.get_active_snapshot(workspace_id)
        if active is None:
            raise KeyError(f"No active snapshot to rollback for workspace {workspace_id!r}")

        # Determine target snapshot before flipping pointer so RBAC rebuild happens while still safe
        if target_snapshot_id is None:
            snaps = self.catalog_store.list_snapshots(workspace_id, limit=20)
            candidates = [s for s in snaps if s["snapshot_id"] != active["snapshot_id"]]
            if not candidates:
                raise ValueError(f"No previous snapshot available for rollback in {workspace_id!r}")
            target_snap = candidates[0]
        else:
            target_snap = self.catalog_store.get_snapshot(workspace_id, target_snapshot_id)
            if target_snap is None:
                raise KeyError(f"Rollback target {target_snapshot_id!r} not found in {workspace_id!r}")

        manifest = SnapshotManifest.model_validate(target_snap["manifest"])
        rbac_policy_key = f"workspaces/{workspace_id}/rbac/active_policy.json"
        if current_rbac_policy is None and self.object_store.exists(rbac_policy_key):
            current_rbac_policy = WorkspaceRBACPolicy.model_validate_json(
                self.object_store.get_bytes(rbac_policy_key).decode("utf-8")
            )
        if current_rbac_policy is not None:
            owner_gold = self.object_store.resolve_path(manifest.gold_duckdb_key)
            role_keys, r_tbls, r_cols = materialize_role_gold_databases(
                workspace_id=workspace_id,
                snapshot_id=manifest.snapshot_id,
                owner_gold_duckdb_path=owner_gold,
                rbac_policy=current_rbac_policy,
                object_store=self.object_store,
            )
            recon = reconcile_silver_and_gold(
                silver_tables=manifest.silver_tables,
                object_store=self.object_store,
                gold_duckdb_path=owner_gold,
                role_db_paths={r: self.object_store.resolve_path(k) for r, k in role_keys.items()},
                role_restricted_columns=r_cols,
                role_restricted_tables=r_tbls,
            )
            if not recon.passed:
                raise ReconciliationError(
                    "Rollback blocked by RBAC reconciliation: " + "; ".join(recon.failures)
                )
            manifest = manifest.model_copy(
                update={
                    "role_duckdb_keys": role_keys,
                    "rbac_policy_version": current_rbac_policy.policy_version,
                }
            )
            self.catalog_store.save_snapshot(
                snapshot_id=manifest.snapshot_id,
                workspace_id=workspace_id,
                idempotency_key=target_snap["idempotency_key"],
                parser_version=target_snap["parser_version"],
                schema_hash=target_snap["schema_hash"],
                manifest=manifest.model_dump(),
                dq_report=target_snap["dq_report"],
                publish_status="staging",
            )

        self.catalog_store.rollback_snapshot(
            workspace_id, target_snapshot_id=manifest.snapshot_id, reason=reason
        )
        self.metrics.inc("datamate_rollback_total", labels={"workspace_id": workspace_id})
        return manifest

    def get_workspace_rbac_state(self, workspace_id: str) -> dict[str, Any]:
        """Return workspace RBAC policy merged with all discovered columns (fail-closed `unreviewed` by default)."""
        rbac_policy_key = f"workspaces/{workspace_id}/rbac/active_policy.json"
        if self.object_store.exists(rbac_policy_key):
            policy = WorkspaceRBACPolicy.model_validate_json(
                self.object_store.get_bytes(rbac_policy_key).decode("utf-8")
            )
        else:
            policy = WorkspaceRBACPolicy(workspace_id=workspace_id, policy_version="rbac-v1")

        cls_map = policy.classification_map()
        active = self.catalog_store.get_active_snapshot(workspace_id)
        merged_classifications: list[ColumnClassification] = []
        if active is not None:
            manifest = SnapshotManifest.model_validate(active["manifest"])
            suggested = suggest_unreviewed_classifications(manifest.silver_tables)
            for s in suggested:
                key = (s.table_name.lower(), s.column_name.lower())
                if key in cls_map:
                    merged_classifications.append(cls_map[key])
                else:
                    merged_classifications.append(s)
        else:
            merged_classifications = list(policy.classifications)

        merged_policy = policy.model_copy(update={"classifications": merged_classifications})
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": active["snapshot_id"] if active else None,
            "policy": merged_policy.model_dump(),
        }

    def apply_rbac_policy(
        self,
        *,
        workspace_id: str,
        policy: WorkspaceRBACPolicy,
    ) -> dict[str, Any]:
        """Persist updated RBAC policy and rebuild + reconcile all physical role DuckDBs for active snapshot."""
        bumped_ver = f"rbac-{uuid.uuid4().hex[:8]}"
        updated_policy = policy.model_copy(
            update={"workspace_id": workspace_id, "policy_version": bumped_ver}
        )
        rbac_policy_key = f"workspaces/{workspace_id}/rbac/active_policy.json"
        self.object_store.put_bytes(
            rbac_policy_key,
            updated_policy.model_dump_json(indent=2).encode("utf-8"),
        )
        active = self.catalog_store.get_active_snapshot(workspace_id)
        if active is None:
            return {
                "workspace_id": workspace_id,
                "active_snapshot_id": None,
                "rbac_policy_version": updated_policy.policy_version,
                "roles_materialized": [],
            }
        manifest = SnapshotManifest.model_validate(active["manifest"])
        owner_gold = self.object_store.resolve_path(manifest.gold_duckdb_key)
        role_keys, r_tbls, r_cols = materialize_role_gold_databases(
            workspace_id=workspace_id,
            snapshot_id=manifest.snapshot_id,
            owner_gold_duckdb_path=owner_gold,
            rbac_policy=updated_policy,
            object_store=self.object_store,
        )
        recon = reconcile_silver_and_gold(
            silver_tables=manifest.silver_tables,
            object_store=self.object_store,
            gold_duckdb_path=owner_gold,
            role_db_paths={r: self.object_store.resolve_path(k) for r, k in role_keys.items()},
            role_restricted_columns=r_cols,
            role_restricted_tables=r_tbls,
        )
        if not recon.passed:
            raise ReconciliationError("RBAC policy update blocked by reconciliation: " + "; ".join(recon.failures))
        new_manifest = manifest.model_copy(
            update={
                "role_duckdb_keys": role_keys,
                "rbac_policy_version": updated_policy.policy_version,
            }
        )
        self.catalog_store.save_snapshot(
            snapshot_id=new_manifest.snapshot_id,
            workspace_id=workspace_id,
            idempotency_key=active["idempotency_key"],
            parser_version=active["parser_version"],
            schema_hash=active["schema_hash"],
            manifest=new_manifest.model_dump(),
            dq_report=active["dq_report"],
            publish_status="published",
        )
        return {
            "workspace_id": workspace_id,
            "active_snapshot_id": new_manifest.snapshot_id,
            "rbac_policy_version": updated_policy.policy_version,
            "roles_materialized": sorted(role_keys.keys()),
        }

    def ingest_directory(
        self,
        *,
        workspace_id: str,
        directory: Path,
        trace_id: str | None = None,
        force_reingest: bool = False,
        ingest_mode: str = "full_replace",
        confirm_data_reduction: bool = False,
        primary_keys: dict[str, list[str]] | None = None,
        order_keys: dict[str, str] | None = None,
        version_columns: dict[str, str] | None = None,
        rbac_policy: WorkspaceRBACPolicy | None = None,
    ) -> tuple[SnapshotManifest, DQReport]:
        files = [(p.name, p) for p in sorted(directory.iterdir()) if p.is_file()]
        return self.ingest_files(
            workspace_id=workspace_id,
            input_files=files,
            trace_id=trace_id,
            force_reingest=force_reingest,
            ingest_mode=ingest_mode,
            confirm_data_reduction=confirm_data_reduction,
            primary_keys=primary_keys,
            order_keys=order_keys,
            version_columns=version_columns,
            rbac_policy=rbac_policy,
        )
