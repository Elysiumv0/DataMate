"""Distributed Redis-Backed Ingest Queue & Per-Workspace Distributed Locking.

Decouples heavy file ingestion, connector sync, and Watchdog post-publish scans from the API process:
- API pods enqueue payloads (staged in ObjectStore) onto Redis list `dm:queue:ingest`.
- Independent worker pods (`python -m datamate.interfaces.worker.main`) pull jobs via `BRPOP`,
  acquire a per-workspace distributed lock (`SET dm:lock:ws:<id> <token> NX EX 300`),
  execute `IngestPipeline.ingest_files(...)`, and fire post-publish Watchdog/Monitor hooks.
- Exposes the exact same API surface as in-process `AsyncIngestQueue`.
"""

from __future__ import annotations

import json
import tempfile
import uuid
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol

from datamate.infra.observability.logging import get_logger
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.queue import AsyncJobMeta


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class RedisLike(Protocol):
    def lpush(self, name: str, *values: str) -> Any: ...
    def brpop(self, keys: list[str] | str, timeout: int = 0) -> Any: ...
    def set(self, name: str, value: str, nx: bool = False, ex: int | None = None) -> Any: ...
    def get(self, name: str) -> Any: ...
    def delete(self, *names: str) -> Any: ...
    def lrange(self, name: str, start: int, end: int) -> list[Any]: ...
    def ltrim(self, name: str, start: int, end: int) -> Any: ...


_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


class RedisIngestQueue:
    """Production distributed job queue backed by Redis + ObjectStore payload staging."""

    QUEUE_KEY = "dm:queue:ingest"

    def __init__(
        self,
        *,
        pipeline: IngestPipeline,
        redis_client: Any,
        lock_ttl_seconds: int = 300,
    ) -> None:
        self.pipeline = pipeline
        self.redis = redis_client
        self.lock_ttl_seconds = lock_ttl_seconds
        self._logger = get_logger("datamate.ingestion.redis_queue")
        self._post_publish_hooks: list[Callable[[str, str], None]] = []

    @classmethod
    def from_url(cls, *, pipeline: IngestPipeline, redis_url: str) -> "RedisIngestQueue":
        try:
            import redis  # type: ignore[import-untyped]
        except ImportError as exc:
            raise RuntimeError("Install 'redis' package (`pip install redis`) to use RedisIngestQueue.") from exc
        client = redis.Redis.from_url(redis_url, decode_responses=True)
        return cls(pipeline=pipeline, redis_client=client)

    def add_post_publish_hook(self, hook: Callable[[str, str], None]) -> None:
        self._post_publish_hooks.append(hook)

    def fire_post_publish_hooks(self, workspace_id: str, snapshot_id: str) -> None:
        for hook in list(self._post_publish_hooks):
            try:
                hook(workspace_id, snapshot_id)
            except Exception as exc:
                self._logger.warning(
                    "post_publish_hook_failed",
                    workspace_id=workspace_id,
                    snapshot_id=snapshot_id,
                    error=f"{type(exc).__name__}: {exc}",
                )

    def _job_key(self, job_id: str) -> str:
        return f"dm:job:{job_id}"

    def _ws_jobs_key(self, workspace_id: str) -> str:
        return f"dm:ws_jobs:{workspace_id}"

    def _save_job_meta(self, meta: AsyncJobMeta) -> None:
        self.redis.set(self._job_key(meta.job_id), json.dumps(asdict(meta), ensure_ascii=False), ex=86400 * 7)

    @staticmethod
    def _load_job_meta(raw: str) -> AsyncJobMeta:
        return AsyncJobMeta(**json.loads(raw))

    def submit_files(
        self,
        *,
        workspace_id: str,
        file_payloads: list[tuple[str, bytes]],
        source_type: str = "upload",
        source_label: str = "",
        ingest_mode: str = "auto",
        confirm_data_reduction: bool = False,
        rbac_policy: Any | None = None,
    ) -> AsyncJobMeta:
        job_id = f"job_{uuid.uuid4().hex[:12]}"
        label = source_label or ", ".join(name for name, _ in file_payloads[:3])

        # Stage uploaded bytes into ObjectStore so ANY remote worker pod can pull them!
        staged_keys: list[tuple[str, str]] = []
        for idx, (fname, raw_bytes) in enumerate(file_payloads):
            safe_name = Path(fname).name
            obj_key = f"workspaces/{workspace_id}/staging/{job_id}/{idx:02d}_{safe_name}"
            self.pipeline.object_store.put_bytes(obj_key, raw_bytes)
            staged_keys.append((safe_name, obj_key))

        meta = AsyncJobMeta(
            job_id=job_id,
            workspace_id=workspace_id,
            source_type=source_type,
            source_label=label,
            state="QUEUED",
        )
        self._save_job_meta(meta)
        self.redis.lpush(self._ws_jobs_key(workspace_id), job_id)
        self.redis.ltrim(self._ws_jobs_key(workspace_id), 0, 199)

        envelope = {
            "job_id": job_id,
            "workspace_id": workspace_id,
            "source_type": source_type,
            "source_label": label,
            "staged_keys": staged_keys,
            "ingest_mode": ingest_mode,
            "confirm_data_reduction": confirm_data_reduction,
        }
        self.redis.lpush(self.QUEUE_KEY, json.dumps(envelope, ensure_ascii=False))
        return meta

    def get_job(self, workspace_id: str, job_id: str) -> dict[str, Any] | None:
        raw = self.redis.get(self._job_key(job_id))
        if raw:
            meta = self._load_job_meta(raw)
            if meta.workspace_id != workspace_id:
                return None
            out = asdict(meta)
            cat = self.pipeline.catalog_store.get_job(workspace_id, job_id)
            if cat:
                out.setdefault("snapshot_id", cat.get("snapshot_id"))
            return out
        return self.pipeline.catalog_store.get_job(workspace_id, job_id)

    def list_jobs(self, workspace_id: str, limit: int = 25) -> list[dict[str, Any]]:
        ids = self.redis.lrange(self._ws_jobs_key(workspace_id), 0, max(0, limit - 1))
        out: list[dict[str, Any]] = []
        for jid in ids:
            j = self.get_job(workspace_id, str(jid))
            if j is not None:
                out.append(j)
        return out

    def process_next_job(self, *, timeout_s: int = 2) -> dict[str, Any] | None:
        """Pop and execute one job from Redis with a distributed per-workspace lock."""
        popped = self.redis.brpop(self.QUEUE_KEY, timeout=timeout_s)
        if not popped:
            return None
        _, raw_env = popped
        env = json.loads(raw_env)
        job_id = str(env["job_id"])
        ws_id = str(env["workspace_id"])
        lock_key = f"dm:lock:ws:{ws_id}"
        lock_val = uuid.uuid4().hex

        acquired = bool(self.redis.set(lock_key, lock_val, nx=True, ex=self.lock_ttl_seconds))
        if not acquired:
            # Another worker is actively publishing for this workspace -> re-queue cleanly
            self.redis.lpush(self.QUEUE_KEY, raw_env)
            return None

        raw_meta = self.redis.get(self._job_key(job_id))
        meta = (
            self._load_job_meta(raw_meta)
            if raw_meta
            else AsyncJobMeta(
                job_id=job_id,
                workspace_id=ws_id,
                source_type=str(env.get("source_type") or "upload"),
                source_label=str(env.get("source_label") or ""),
                state="RUNNING",
            )
        )
        meta.state = "RUNNING"
        meta.updated_at = _utc_now()
        self._save_job_meta(meta)

        try:
            with tempfile.TemporaryDirectory(prefix=f"dm_worker_{job_id}_") as td:
                tdp = Path(td)
                staged_files: list[tuple[str, Path]] = []
                for fname, obj_key in env["staged_keys"]:
                    local_src = self.pipeline.object_store.resolve_path(obj_key)
                    dst = tdp / Path(fname).name
                    dst.write_bytes(local_src.read_bytes())
                    staged_files.append((fname, dst))

                manifest, dq = self.pipeline.ingest_files(
                    workspace_id=ws_id,
                    input_files=staged_files,
                    ingest_mode=str(env.get("ingest_mode") or "auto"),
                    confirm_data_reduction=bool(env.get("confirm_data_reduction", False)),
                    job_id=job_id,
                )
            meta.snapshot_id = manifest.snapshot_id
            meta.dq_status = dq.overall_status
            meta.state = "POST_PROCESSING"
            meta.updated_at = _utc_now()
            self._save_job_meta(meta)

            self.fire_post_publish_hooks(ws_id, manifest.snapshot_id)

            meta.state = "READY"
            meta.updated_at = _utc_now()
            self._save_job_meta(meta)
            return asdict(meta)
        except Exception as exc:
            meta.state = "FAILED"
            meta.error_code = type(exc).__name__
            meta.error_message = str(exc)[:500]
            meta.updated_at = _utc_now()
            self._save_job_meta(meta)
            self._logger.error("redis_worker_job_failed", job_id=job_id, workspace_id=ws_id, error=str(exc))
            return asdict(meta)
        finally:
            # Cleanup staging objects and release distributed workspace lock safely
            for _, obj_key in env.get("staged_keys") or []:
                try:
                    self.pipeline.object_store.delete(obj_key)
                except Exception:
                    pass
            try:
                if hasattr(self.redis, "eval"):
                    self.redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_val)
                elif self.redis.get(lock_key) == lock_val:
                    self.redis.delete(lock_key)
            except Exception:
                pass
