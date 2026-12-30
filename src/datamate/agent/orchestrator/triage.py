"""Schema-driven Workspace Capabilities loader (zero keyword regex on user questions)."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
import threading

import duckdb

from datamate.agent.tools.sandbox import readonly_duckdb_config

_CAPS_CACHE_LOCK = threading.Lock()
_CAPS_CACHE: OrderedDict[tuple[str, int, int], "WorkspaceCapabilities"] = OrderedDict()
_CAPS_CACHE_MAXSIZE = 256


@dataclass
class WorkspaceCapabilities:
    """Industry-agnostic capability summary loaded strictly from Gold DuckDB metadata."""

    guardrails: dict[str, str] = field(default_factory=dict)
    table_count: int = 0
    has_dedup_views: bool = False


def load_workspace_capabilities(gold_duckdb_path: Path) -> WorkspaceCapabilities:
    """Inspect Gold metadata tables with immutable per-snapshot/role LRU caching (zero regex)."""
    resolved = gold_duckdb_path.resolve()
    try:
        st = resolved.stat()
        cache_key: tuple[str, int, int] | None = (str(resolved), st.st_mtime_ns, st.st_size)
    except OSError:
        cache_key = None

    if cache_key is not None:
        with _CAPS_CACHE_LOCK:
            cached = _CAPS_CACHE.get(cache_key)
            if cached is not None:
                _CAPS_CACHE.move_to_end(cache_key)
                return WorkspaceCapabilities(
                    guardrails=dict(cached.guardrails),
                    table_count=cached.table_count,
                    has_dedup_views=cached.has_dedup_views,
                )

    con = duckdb.connect(str(gold_duckdb_path), read_only=True, config=readonly_duckdb_config())
    try:
        tables = {
            r[0].lower()
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()
        }
        guardrails: dict[str, str] = {}
        if "_dm_negative_guardrails" in tables:
            guardrails = {
                str(code): str(reason)
                for code, reason in con.execute("SELECT code, reason FROM _dm_negative_guardrails").fetchall()
            }
        table_count = 0
        if "_dm_semantic_tables" in tables:
            table_count = int(con.execute("SELECT COUNT(*) FROM _dm_semantic_tables").fetchone()[0])
        has_dedup = any(t.startswith("_dm_dedup_") for t in tables)
        result = WorkspaceCapabilities(
            guardrails=guardrails,
            table_count=table_count,
            has_dedup_views=has_dedup,
        )
    finally:
        con.close()

    if cache_key is not None:
        with _CAPS_CACHE_LOCK:
            _CAPS_CACHE[cache_key] = result
            _CAPS_CACHE.move_to_end(cache_key)
            while len(_CAPS_CACHE) > _CAPS_CACHE_MAXSIZE:
                _CAPS_CACHE.popitem(last=False)
    return WorkspaceCapabilities(
        guardrails=dict(result.guardrails),
        table_count=result.table_count,
        has_dedup_views=result.has_dedup_views,
    )
