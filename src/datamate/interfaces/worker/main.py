"""Dedicated Production Worker Process:
- Consumes distributed ingest jobs from Redis (`RedisIngestQueue`)
- Executes post-publish Watchdog statistical scans & compile-once NL Monitors
- Runs periodic WAP Snapshot Garbage Collection (`prune_workspace_snapshots`)
"""

from __future__ import annotations

import os
import signal
import time

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.watchdog.investigator import ProactiveWatchdogAgent, WatchdogStore
from datamate.agent.watchdog.monitors import MonitorStore, evaluate_workspace_monitors
from datamate.core.config import DataMateConfig
from datamate.core.contracts.data import SnapshotManifest
from datamate.core.contracts.security import Principal
from datamate.infra.llm.client import OpenAICompatibleModelClient
from datamate.infra.memory.store import AgentMemoryStore
from datamate.infra.observability.logging import configure_logging, get_logger
from datamate.infra.storage import build_catalog_store, build_object_store
from datamate.infra.storage.gc import prune_workspace_snapshots
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.redis_queue import RedisIngestQueue


def main() -> None:
    configure_logging(json_output=True, level=os.getenv("DATAMATE_LOG_LEVEL", "INFO"))
    logger = get_logger("datamate.worker")
    redis_url = os.getenv("DATAMATE_REDIS_URL", "redis://redis:6379/0")
    keep_snapshots = int(os.getenv("DATAMATE_GC_KEEP_SNAPSHOTS", "5"))

    cfg = DataMateConfig.from_env()
    obj_store = build_object_store(cfg)
    cat_store = build_catalog_store(cfg)
    pipeline = IngestPipeline(config=cfg, object_store=obj_store, catalog_store=cat_store)
    mem_store = AgentMemoryStore(cfg.data_root / "memory.sqlite")
    agent = DataMateAgent(
        model_client=OpenAICompatibleModelClient(cfg.model),
        memory_store=mem_store,
        config=AgentConfig(enable_query_cache=True),
    )
    watchdog = ProactiveWatchdogAgent(agent=agent, store=WatchdogStore(cfg.data_root / "watchdog.sqlite"))
    monitor_store = MonitorStore(cfg.data_root / "monitors.sqlite")
    queue = RedisIngestQueue.from_url(pipeline=pipeline, redis_url=redis_url)

    def _on_publish(workspace_id: str, snapshot_id: str) -> None:
        snap = cat_store.get_active_snapshot(workspace_id)
        if snap is None:
            return
        man = SnapshotManifest.model_validate(snap["manifest"])
        owner_p = Principal(
            user_id="system_worker",
            workspace_id=workspace_id,
            role_id="owner",
            is_owner=True,
            allowed_tags=["public_ops", "financial_sensitive", "pii", "hr_payroll"],
            rbac_policy_version=man.rbac_policy_version or "rbac-v0",
            ui_can_view_sql=True,
        )
        watchdog.run(
            principal=owner_p,
            catalog_store=cat_store,
            object_store=obj_store,
            mode="scan_only",
            max_signals=6,
        )
        owner_db = obj_store.resolve_path(man.gold_duckdb_key)
        evaluate_workspace_monitors(
            workspace_id=workspace_id,
            store=monitor_store,
            db_path=owner_db,
            snapshot_id=snapshot_id,
        )
        gc_rep = prune_workspace_snapshots(
            workspace_id=workspace_id,
            catalog_store=cat_store,
            object_store=obj_store,
            keep_recent=keep_snapshots,
        )
        if gc_rep.snapshots_pruned:
            logger.info(
                "snapshot_gc_completed",
                workspace_id=workspace_id,
                pruned=gc_rep.snapshots_pruned,
                bytes_reclaimed=gc_rep.bytes_reclaimed,
            )

    queue.add_post_publish_hook(_on_publish)

    stop = False

    def _handle_sig(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)
    logger.info("datamate_worker_started", redis_url=redis_url)
    while not stop:
        try:
            res = queue.process_next_job(timeout_s=2)
            if res:
                logger.info("worker_job_finished", job_id=res.get("job_id"), state=res.get("state"))
        except Exception as exc:
            logger.error("worker_loop_error", error=f"{type(exc).__name__}: {exc}")
            time.sleep(1.0)
    logger.info("datamate_worker_stopped")


if __name__ == "__main__":
    main()
