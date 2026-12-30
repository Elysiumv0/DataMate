"""Non-blocking Async Ingest Job Queue with per-workspace serialization and CatalogStore state tracking."""

from __future__ import annotations

import shutil
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from datamate.infra.observability.logging import get_logger
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.rbac import WorkspaceRBACPolicy


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class AsyncJobMeta:
    job_id: str
    workspace_id: str
    source_type: str
    source_label: str
    state: str = "QUEUED"
    snapshot_id: str | None = None
    dq_status: str | None = None
    tables_count: int | None = None
    error_code: str | None = None
    error_message: str | None = None
    created_at: str = field(default_factory=_utc_now_iso)
    updated_at: str = field(default_factory=_utc_now_iso)
    elapsed_seconds: float | None = None


class AsyncIngestQueue:
    """Bounded worker pool executing heavy Excel/CSV/Connector ingests asynchronously without blocking API."""

    def __init__(
        self,
        pipeline: IngestPipeline,
        *,
        max_workers: int = 2,
        on_snapshot_published: Callable[[str, str], None] | None = None,
    ) -> None:
        self.pipeline = pipeline
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="dm-ingest")
        self._lock = threading.Lock()
        self._ws_locks: dict[str, threading.Lock] = {}
        self._jobs: dict[str, AsyncJobMeta] = {}
        self._logger = get_logger("datamate.ingestion.queue")
        self._post_publish_hooks: list[Callable[[str, str], None]] = []
        if on_snapshot_published is not None:
            self._post_publish_hooks.append(on_snapshot_published)

    def add_post_publish_hook(self, hook: Callable[[str, str], None]) -> None:
        """Register a non-blocking callback invoked with (workspace_id, snapshot_id) after every READY publish."""
        with self._lock:
            self._post_publish_hooks.append(hook)

    def fire_post_publish_hooks(self, workspace_id: str, snapshot_id: str) -> None:
        with self._lock:
            hooks = list(self._post_publish_hooks)
        for hook in hooks:
            try:
                hook(workspace_id, snapshot_id)
            except Exception as exc:
                self._logger.warning(
                    "post_publish_hook_failed",
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    error=str(exc)[:300],
                )

    def _get_ws_lock(self, workspace_id: str) -> threading.Lock:
        with self._lock:
            lk = self._ws_locks.get(workspace_id)
            if lk is None:
                lk = threading.Lock()
                self._ws_locks[workspace_id] = lk
            return lk

    def submit_files(
        self,
        *,
        workspace_id: str,
        file_payloads: list[tuple[str, bytes]],
        source_type: str = "upload",
        source_label: str = "",
        ingest_mode: str = "auto",
        confirm_data_reduction: bool = False,
        rbac_policy: WorkspaceRBACPolicy | None = None,
        on_complete: Callable[[AsyncJobMeta], None] | None = None,
    ) -> AsyncJobMeta:
        """Persist uploaded bytes to a staging temp dir, record QUEUED job, and schedule worker."""
        job_id = f"job_{uuid.uuid4().hex[:12]}"
        label = source_label or ", ".join(name for name, _ in file_payloads[:3])
        meta = AsyncJobMeta(
            job_id=job_id,
            workspace_id=workspace_id,
            source_type=source_type,
            source_label=label,
            state="QUEUED",
        )
        # Stage bytes immediately so request handler can close UploadFile streams and return 202 right away
        staging_dir = Path(tempfile.mkdtemp(prefix=f"dm_q_{job_id}_"))
        staged_files: list[tuple[str, Path]] = []
        for fname, raw in file_payloads:
            safe_name = Path(fname or "upload.csv").name
            dst = staging_dir / safe_name
            dst.write_bytes(raw)
            staged_files.append((safe_name, dst))

        self.pipeline.catalog_store.create_job(
            job_id=job_id,
            workspace_id=workspace_id,
            idempotency_key=f"queued:{job_id}",
            trace_id=f"tr_{uuid.uuid4().hex[:12]}",
            parser_version=self.pipeline.config.parser_version,
        )
        self.pipeline.catalog_store.update_job_state(job_id=job_id, state="QUEUED")

        with self._lock:
            self._jobs[job_id] = meta

        self._executor.submit(
            self._run_job,
            meta,
            staging_dir,
            staged_files,
            ingest_mode,
            confirm_data_reduction,
            rbac_policy,
            on_complete,
        )
        return meta

    def _run_job(
        self,
        meta: AsyncJobMeta,
        staging_dir: Path,
        staged_files: list[tuple[str, Path]],
        ingest_mode: str,
        confirm_data_reduction: bool,
        rbac_policy: WorkspaceRBACPolicy | None,
        on_complete: Callable[[AsyncJobMeta], None] | None,
    ) -> None:
        ws_lock = self._get_ws_lock(meta.workspace_id)
        t0 = time.perf_counter()
        try:
            with ws_lock:
                manifest, dq = self.pipeline.ingest_files(
                    workspace_id=meta.workspace_id,
                    input_files=staged_files,
                    job_id=meta.job_id,
                    ingest_mode=ingest_mode,
                    confirm_data_reduction=confirm_data_reduction,
                    rbac_policy=rbac_policy,
                )
            with self._lock:
                meta.state = "POST_PROCESSING"
                meta.snapshot_id = manifest.snapshot_id
                meta.updated_at = _utc_now_iso()
            # Trigger post-publish Watchdog scan & Custom NL Monitor evaluations BEFORE marking job READY
            # so any UI/client polling READY immediately sees fresh insights & triggered monitors (zero race!)
            self.fire_post_publish_hooks(meta.workspace_id, manifest.snapshot_id)
            with self._lock:
                meta.state = "READY"
                meta.snapshot_id = manifest.snapshot_id
                meta.dq_status = dq.overall_status
                meta.tables_count = len(manifest.silver_tables)
                meta.elapsed_seconds = round(time.perf_counter() - t0, 3)
                meta.updated_at = _utc_now_iso()
            # Ensure job row in catalog reflects READY even if ingest hit idempotency cache
            self.pipeline.catalog_store.update_job_state(
                job_id=meta.job_id, state="READY", snapshot_id=manifest.snapshot_id
            )
        except Exception as exc:
            with self._lock:
                meta.state = "FAILED"
                meta.error_code = type(exc).__name__
                meta.error_message = str(exc)[:500]
                meta.elapsed_seconds = round(time.perf_counter() - t0, 3)
                meta.updated_at = _utc_now_iso()
            self.pipeline.catalog_store.update_job_state(
                job_id=meta.job_id,
                state="FAILED",
                error_code=meta.error_code,
                error_message=meta.error_message,
            )
            self._logger.error(
                "async_ingest_failed",
                job_id=meta.job_id,
                workspace_id=meta.workspace_id,
                error_code=meta.error_code,
                error=meta.error_message,
            )
        finally:
            shutil.rmtree(staging_dir, ignore_errors=True)
            if on_complete is not None:
                try:
                    on_complete(meta)
                except Exception:
                    pass

    def get_job(self, workspace_id: str, job_id: str) -> dict[str, Any] | None:
        cat_row = self.pipeline.catalog_store.get_job(workspace_id, job_id)
        with self._lock:
            mem = self._jobs.get(job_id)
        if cat_row is None and (mem is None or mem.workspace_id != workspace_id):
            return None
        out: dict[str, Any] = dict(cat_row) if cat_row else {}
        if mem is not None and mem.workspace_id == workspace_id:
            out.setdefault("job_id", mem.job_id)
            out.setdefault("workspace_id", mem.workspace_id)
            if mem.state == "POST_PROCESSING":
                out["state"] = "POST_PROCESSING"
            out["source_type"] = mem.source_type
            out["source_label"] = mem.source_label
            if mem.dq_status is not None:
                out["dq_status"] = mem.dq_status
            if mem.tables_count is not None:
                out["tables_count"] = mem.tables_count
            if mem.elapsed_seconds is not None:
                out["elapsed_seconds"] = mem.elapsed_seconds
        return out

    def list_jobs(self, workspace_id: str, limit: int = 25) -> list[dict[str, Any]]:
        rows = self.pipeline.catalog_store.list_jobs(workspace_id, limit=limit)
        with self._lock:
            mem_map = {k: v for k, v in self._jobs.items() if v.workspace_id == workspace_id}
        enriched: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            mem = mem_map.get(str(d.get("job_id")))
            if mem is not None:
                d["source_type"] = mem.source_type
                d["source_label"] = mem.source_label
                d["dq_status"] = mem.dq_status
                d["tables_count"] = mem.tables_count
                d["elapsed_seconds"] = mem.elapsed_seconds
            enriched.append(d)
        return enriched

    def shutdown(self, wait: bool = False) -> None:
        self._executor.shutdown(wait=wait)
