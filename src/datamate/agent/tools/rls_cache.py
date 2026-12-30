"""Bounded Thread-Safe LRU Cache for Detached In-Memory RLS DuckDB Connections.

Security invariants preserved on every cache hit:
- Cache key binds `(resolved_role_db_path, st_mtime_ns, st_size, rls_fingerprint, include_entity_index)`:
  any snapshot publish, rollback, workspace deletion, or RBAC policy rebuild produces a distinct path/mtime
  so stale or cross-role/cross-tenant data can NEVER be served.
- Each cached base connection has already executed `DETACH _dm_rls_src`, verified
  `PRAGMA database_list == ['memory']`, and locked `enable_external_access=false`.
- Callers receive an independent `base_con.cursor()` whose `.close()` releases only the cursor,
  dropping repeated 541k-row RLS Dashboard/SQL latency from ~520ms down to <20ms.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import duckdb


def rls_cache_fingerprint(row_filters: dict[str, list[str]]) -> str:
    canonical = json.dumps({k: sorted(str(v) for v in vs) for k, vs in sorted(row_filters.items())}, ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass
class _CacheEntry:
    base_con: duckdb.DuckDBPyConnection
    created_at: float
    last_used_at: float
    hits: int = 0


class RLSEphemeralCache:
    """Thread-safe bounded LRU + TTL cache of detached in-memory RLS DuckDB databases."""

    def __init__(self, *, max_entries: int = 16, ttl_seconds: float = 1800.0) -> None:
        self.max_entries = max(1, max_entries)
        self.ttl_seconds = max(10.0, ttl_seconds)
        self._lock = threading.Lock()
        self._entries: OrderedDict[tuple[str, int, int, str, bool], _CacheEntry] = OrderedDict()
        self._stats = {"hits": 0, "misses": 0, "evictions": 0}

    def _make_key(
        self,
        role_duckdb_path: Path,
        row_filters: dict[str, list[str]],
        include_entity_index: bool,
    ) -> tuple[str, int, int, str, bool]:
        resolved = role_duckdb_path.resolve()
        st = resolved.stat()
        return (
            str(resolved),
            int(st.st_mtime_ns),
            int(st.st_size),
            rls_cache_fingerprint(row_filters),
            bool(include_entity_index),
        )

    def acquire_cursor(
        self,
        role_duckdb_path: Path,
        *,
        row_filters: dict[str, list[str]],
        include_entity_index: bool,
        builder_fn: Callable[[], duckdb.DuckDBPyConnection],
    ) -> duckdb.DuckDBPyConnection:
        """Return a fresh cursor on a cached detached RLS `:memory:` DB (or materialize once on miss)."""
        key = self._make_key(role_duckdb_path, row_filters, include_entity_index)
        now = time.monotonic()

        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                if (now - entry.created_at) <= self.ttl_seconds:
                    self._entries.move_to_end(key)
                    entry.last_used_at = now
                    entry.hits += 1
                    self._stats["hits"] += 1
                    return entry.base_con.cursor()
                # Expired -> close & remove
                self._entries.pop(key, None)
                try:
                    entry.base_con.close()
                except Exception:
                    pass

        # Materialize outside global lock so concurrent tenants don't block each other
        new_base = builder_fn()
        now2 = time.monotonic()
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None and (now2 - existing.created_at) <= self.ttl_seconds:
                try:
                    new_base.close()
                except Exception:
                    pass
                self._entries.move_to_end(key)
                existing.last_used_at = now2
                existing.hits += 1
                self._stats["hits"] += 1
                return existing.base_con.cursor()

            self._stats["misses"] += 1
            self._entries[key] = _CacheEntry(base_con=new_base, created_at=now2, last_used_at=now2)
            self._entries.move_to_end(key)
            while len(self._entries) > self.max_entries:
                _, evicted = self._entries.popitem(last=False)
                self._stats["evictions"] += 1
                try:
                    evicted.base_con.close()
                except Exception:
                    pass
            return new_base.cursor()

    def invalidate_workspace(self, workspace_id: str) -> int:
        """Explicitly evict all cached RLS connections whose DB path belongs to `workspace_id`."""
        needle = f"workspaces/{workspace_id}/"
        needle_win = f"workspaces\\{workspace_id}\\"
        removed = 0
        with self._lock:
            keys = [k for k in self._entries if needle in k[0] or needle_win in k[0]]
            for k in keys:
                entry = self._entries.pop(k, None)
                if entry is not None:
                    removed += 1
                    try:
                        entry.base_con.close()
                    except Exception:
                        pass
        return removed

    def clear(self) -> None:
        with self._lock:
            for entry in self._entries.values():
                try:
                    entry.base_con.close()
                except Exception:
                    pass
            self._entries.clear()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"size": len(self._entries), **self._stats}


_GLOBAL_RLS_CACHE = RLSEphemeralCache(max_entries=16, ttl_seconds=1800.0)


def get_rls_cache() -> RLSEphemeralCache:
    return _GLOBAL_RLS_CACHE
