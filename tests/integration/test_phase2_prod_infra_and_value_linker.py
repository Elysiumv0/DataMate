"""Comprehensive tests for Part 1 (SOTA Agent Engineering) & Part 2 (Phase 2 Production Infra):
1. 0-LLM Pre-Query Entity/Value Linker + Nullability Profiling (incl. strict RLS isolation!).
2. RLS Ephemeral LRU Cache (hit/miss, DETACH invariant, automatic mtime/policy invalidation).
3. WAP Snapshot Garbage Collection (preserves active + recent + carry-forward Parquet files!).
4. Versioned SQL Migration Runner (idempotency + tamper/checksum detection).
5. OS-Isolated Python Sandbox Microservice (auth token, path-jail 403, AST block, valid Pandas exec).
6. Distributed RedisIngestQueue (ObjectStore payload staging, distributed workspace lock, worker pop & hook).
"""

from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient

from datamate.agent.context.builder import build_compact_context_card, clear_context_card_cache
from datamate.agent.context.value_linker import build_prequery_value_links
from datamate.agent.tools.rls_cache import RLSEphemeralCache
from datamate.agent.tools.sandbox import create_ephemeral_rls_connection, execute_duckdb_readonly
from datamate.core.config import DataMateConfig
from datamate.infra.storage.catalog_store import SQLiteCatalogStore
from datamate.infra.storage.gc import prune_workspace_snapshots
from datamate.infra.storage.migrator import apply_sqlite_migrations
from datamate.infra.storage.object_store import LocalObjectStore
from datamate.ingestion.pipeline import IngestPipeline
from datamate.ingestion.redis_queue import RedisIngestQueue
from datamate.sandbox_service.server import create_sandbox_app


class _FakeRedis:
    """In-memory Redis double implementing the exact commands used by RedisIngestQueue."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.lists: dict[str, deque[str]] = {}

    def lpush(self, name: str, *values: str) -> int:
        dq = self.lists.setdefault(name, deque())
        for v in values:
            dq.appendleft(str(v))
        return len(dq)

    def brpop(self, keys: list[str] | str, timeout: int = 0) -> tuple[str, str] | None:
        klist = [keys] if isinstance(keys, str) else list(keys)
        for k in klist:
            dq = self.lists.get(k)
            if dq:
                return (k, dq.pop())
        return None

    def set(self, name: str, value: str, nx: bool = False, ex: int | None = None) -> bool:
        if nx and name in self.kv:
            return False
        self.kv[name] = str(value)
        return True

    def get(self, name: str) -> str | None:
        return self.kv.get(name)

    def delete(self, *names: str) -> int:
        removed = 0
        for n in names:
            if n in self.kv:
                del self.kv[n]
                removed += 1
        return removed

    def lrange(self, name: str, start: int, end: int) -> list[str]:
        dq = list(self.lists.get(name) or [])
        if end < 0:
            return dq[start:]
        return dq[start : end + 1]

    def ltrim(self, name: str, start: int, end: int) -> None:
        dq = list(self.lists.get(name) or [])
        self.lists[name] = deque(dq[start : end + 1])


def test_prequery_value_linker_and_nullability_respect_rls(tmp_path: Path) -> None:
    clear_context_card_cache()
    cfg = DataMateConfig(data_root=tmp_path / ".dm")
    obj = LocalObjectStore(cfg.object_store_root)
    cat = SQLiteCatalogStore(cfg.catalog_db_path)
    pipe = IngestPipeline(config=cfg, object_store=obj, catalog_store=cat)

    csv_p = tmp_path / "orders.csv"
    csv_p.write_text(
        "order_id,chi_nhanh,program_status,ghi_chu,doanh_thu\n"
        "0001,CN_HN,Provision 2,,100\n"
        "0002,CN_HN,Breakfast Provision 2,,200\n"
        "0003,CN_HCM,Secret VIP Program,note_hcm,500\n"
        "0004,CN_HCM,Lunch Provision 2,,300\n",
        encoding="utf-8",
    )
    man, _ = pipe.ingest_files(workspace_id="ws_vl", input_files=[("orders.csv", csv_p)])
    gold_db = obj.resolve_path(man.gold_duckdb_key)

    # 1. Context Card includes nullability (ghi_chu is 75% null!) & zero-padded order_id
    card = build_compact_context_card(gold_db)
    assert "null=75%" in card
    assert "zero_padded" in card

    # 2. Value Linker finds all Provision 2 variants for Owner
    owner_links = build_prequery_value_links(
        gold_duckdb_path=gold_db,
        question="Count orders under Provision 2 meal programs",
    )
    assert "Provision 2" in owner_links
    assert "Breakfast Provision 2" in owner_links
    assert "Lunch Provision 2" in owner_links

    # 3. RLS Isolation: CN_HN user MUST NEVER see 'Secret VIP Program' or 'Lunch Provision 2' (CN_HCM only!)
    hn_links = build_prequery_value_links(
        gold_duckdb_path=gold_db,
        question="Show Secret VIP Program and Provision 2 orders",
        row_filters={"chi_nhanh": ["CN_HN"]},
    )
    assert "Breakfast Provision 2" in hn_links
    assert "Secret VIP Program" not in hn_links
    assert "Lunch Provision 2" not in hn_links


def test_rls_lru_cache_hit_detach_and_invalidation(tmp_path: Path) -> None:
    db = tmp_path / "workspaces" / "ws_rls" / "gold" / "snap_1" / "roles" / "operator.duckdb"
    db.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE t(branch VARCHAR, rev INT)")
    con.execute("INSERT INTO t VALUES ('HN', 100), ('HCM', 999)")
    con.close()

    cache = RLSEphemeralCache(max_entries=4, ttl_seconds=300.0)
    built = {"count": 0}

    def _builder() -> duckdb.DuckDBPyConnection:
        built["count"] += 1
        return create_ephemeral_rls_connection(db, row_filters={"branch": ["HN"]}, use_cache=False)

    # Miss -> builds once
    c1 = cache.acquire_cursor(db, row_filters={"branch": ["HN"]}, include_entity_index=False, builder_fn=_builder)
    try:
        assert [str(r[1]) for r in c1.execute("PRAGMA database_list").fetchall()] == ["memory"]
        assert c1.execute("SELECT branch, rev FROM t").fetchall() == [("HN", 100)]
    finally:
        c1.close()

    # Hit -> reuses cached detached DB via cursor without rebuilding
    c2 = cache.acquire_cursor(db, row_filters={"branch": ["HN"]}, include_entity_index=False, builder_fn=_builder)
    try:
        assert c2.execute("SELECT SUM(rev) FROM t").fetchone()[0] == 100
    finally:
        c2.close()

    assert built["count"] == 1
    assert cache.stats()["hits"] == 1
    assert cache.invalidate_workspace("ws_rls") == 1
    assert cache.stats()["size"] == 0


def test_snapshot_gc_protects_active_recent_and_carry_forward_artifacts(tmp_path: Path) -> None:
    cfg = DataMateConfig(data_root=tmp_path / ".dm")
    obj = LocalObjectStore(cfg.object_store_root)
    cat = SQLiteCatalogStore(cfg.catalog_db_path)
    pipe = IngestPipeline(config=cfg, object_store=obj, catalog_store=cat)

    # Snap 1: orders + products
    f_ord = tmp_path / "orders.csv"
    f_prd = tmp_path / "products.csv"
    f_ord.write_text("order_id,rev\nO1,100\n", encoding="utf-8")
    f_prd.write_text("sku,name\nP1,Coffee\n", encoding="utf-8")
    m1, _ = pipe.ingest_files(workspace_id="ws_gc", input_files=[("orders.csv", f_ord), ("products.csv", f_prd)])

    # Snap 2, 3, 4: upsert only orders -> products Parquet from Snap 1 is CARRIED FORWARD!
    for i in range(2, 5):
        f_ord.write_text(f"order_id,rev\nO{i},{i*100}\n", encoding="utf-8")
        pipe.ingest_files(workspace_id="ws_gc", input_files=[("orders.csv", f_ord)], ingest_mode="upsert")

    # Keep only 2 most recent snapshots -> Snap 1 & Snap 2 pruned, BUT products.parquet from Snap 1 MUST survive!
    rep = prune_workspace_snapshots(
        workspace_id="ws_gc",
        catalog_store=cat,
        object_store=obj,
        keep_recent=2,
    )
    assert rep.snapshots_pruned == 2
    assert rep.objects_deleted > 0
    # Snap 1's Gold DB was deleted, while carry-forward products.parquet is still intact!
    assert not obj.exists(m1.gold_duckdb_key)
    prod_key = next(t.parquet_object_key for t in m1.silver_tables if t.table_name == "products")
    assert obj.exists(prod_key)


def test_versioned_sql_migrator_idempotent_and_tamper_detection(tmp_path: Path) -> None:
    mig_dir = tmp_path / "migs"
    mig_dir.mkdir()
    m1 = mig_dir / "001_init.sql"
    m1.write_text("CREATE TABLE demo_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);", encoding="utf-8")
    db_p = tmp_path / "cat.sqlite"

    r1 = apply_sqlite_migrations(db_p, mig_dir)
    assert r1.applied == ["001_init.sql"] and r1.skipped == []

    # Second run is a clean idempotent no-op
    r2 = apply_sqlite_migrations(db_p, mig_dir)
    assert r2.applied == [] and r2.skipped == ["001_init.sql"]

    # Mutating an already-applied migration MUST raise checksum error
    m1.write_text("CREATE TABLE demo_items (id INTEGER PRIMARY KEY, hacked TEXT);", encoding="utf-8")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        apply_sqlite_migrations(db_p, mig_dir)


def test_isolated_python_sandbox_microservice_security_and_exec(tmp_path: Path) -> None:
    data_root = tmp_path / "sandbox_root"
    data_root.mkdir()
    db_p = data_root / "tenant.duckdb"
    con = duckdb.connect(str(db_p))
    con.execute("CREATE TABLE sales(branch VARCHAR, rev DOUBLE)")
    con.execute("INSERT INTO sales VALUES ('HN', 100.0), ('HCM', 250.0)")
    con.close()

    app = create_sandbox_app(allowed_data_root=data_root, shared_token="secret-tok-123")
    client = TestClient(app)

    # 1. Missing/wrong token -> 401
    assert client.post("/v1/execute", json={"db_path": str(db_p), "code": "RESULT = 1"}).status_code == 401

    # 2. Path traversal outside allowed_data_root -> 403
    outside_db = tmp_path / "outside.duckdb"
    outside_db.write_bytes(b"")
    r_esc = client.post(
        "/v1/execute",
        headers={"X-Sandbox-Token": "secret-tok-123"},
        json={"db_path": str(outside_db), "code": "RESULT = 1"},
    )
    assert r_esc.status_code == 403

    # 3. Hostile import blocked by AST
    r_ast = client.post(
        "/v1/execute",
        headers={"X-Sandbox-Token": "secret-tok-123"},
        json={"db_path": str(db_p), "code": "import os\nRESULT = os.listdir('.')"},
    )
    assert r_ast.status_code == 200 and r_ast.json()["ok"] is False

    # 4. Valid Pandas/DuckDB execution with RLS row_filters works end-to-end
    r_ok = client.post(
        "/v1/execute",
        headers={"X-Sandbox-Token": "secret-tok-123"},
        json={
            "db_path": str(db_p),
            "code": "df = query_df('SELECT branch, rev FROM sales')\nRESULT = float(df['rev'].sum())",
            "row_filters": {"branch": ["HN"]},
        },
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["ok"] is True
    assert r_ok.json()["result_value"] == 100.0


def test_redis_ingest_queue_staging_lock_and_hook(tmp_path: Path) -> None:
    cfg = DataMateConfig(data_root=tmp_path / ".dm")
    obj = LocalObjectStore(cfg.object_store_root)
    cat = SQLiteCatalogStore(cfg.catalog_db_path)
    pipe = IngestPipeline(config=cfg, object_store=obj, catalog_store=cat)
    fake_redis = _FakeRedis()
    rq = RedisIngestQueue(pipeline=pipe, redis_client=fake_redis)

    hook_calls: list[tuple[str, str]] = []
    rq.add_post_publish_hook(lambda ws, snap: hook_calls.append((ws, snap)))

    meta = rq.submit_files(
        workspace_id="ws_rq",
        file_payloads=[("orders.csv", b"order_id,rev\nD1,500\nD2,700\n")],
        ingest_mode="full_replace",
    )
    assert meta.state == "QUEUED"
    assert rq.get_job("ws_rq", meta.job_id)["state"] == "QUEUED"

    # Worker pops & processes job
    done = rq.process_next_job(timeout_s=1)
    assert done is not None
    assert done["state"] == "READY"
    assert done["snapshot_id"] is not None
    assert len(hook_calls) == 1
    assert hook_calls[0] == ("ws_rq", done["snapshot_id"])

    # Verify Gold DB actually published with 2 rows and distributed lock released
    snap = cat.get_active_snapshot("ws_rq")
    assert snap is not None
    assert fake_redis.get("dm:lock:ws:ws_rq") is None
    res = execute_duckdb_readonly(obj.resolve_path(snap["manifest"]["gold_duckdb_key"]), "SELECT SUM(rev) FROM orders")
    assert res.ok and res.rows == [[1200]]
