"""Isolated Read-Only DuckDB and Subprocess Python Analytical Sandbox."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from datamate.agent.tools.rls_cache import get_rls_cache

_FORBIDDEN_IMPORTS = {
    "os",
    "sys",
    "subprocess",
    "socket",
    "urllib",
    "http",
    "requests",
    "httpx",
    "shutil",
    "pathlib",
    "ctypes",
    "importlib",
    "multiprocessing",
    "threading",
    "signal",
    "pickle",
    "tempfile",
    "glob",
    "webbrowser",
}

_FORBIDDEN_CALLS = {
    "open",
    "exec",
    "eval",
    "compile",
    "__import__",
    "input",
    "breakpoint",
    "getattr",
    "setattr",
    "delattr",
}


_FORBIDDEN_ATTR_CALLS = {
    "read_csv",
    "read_parquet",
    "read_excel",
    "read_json",
    "read_pickle",
    "read_sql",
    "read_table",
    "read_fwf",
    "read_html",
    "read_feather",
    "to_csv",
    "to_parquet",
    "to_excel",
    "to_json",
    "to_pickle",
    "to_sql",
    "to_feather",
    "loadtxt",
    "savetxt",
    "fromfile",
    "tofile",
    "load",
    "save",
    "savez",
    "memmap",
}


@dataclass
class SandboxResult:
    ok: bool
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    total_rows: int = 0
    truncated: bool = False
    stdout: str = ""
    result_value: Any = None
    charts: list[dict[str, Any]] = field(default_factory=list)
    saved_vars: list[str] = field(default_factory=list)
    error: str | None = None


def create_ephemeral_rls_connection(
    role_duckdb_path: Path,
    *,
    row_filters: dict[str, list[str]],
    memory_limit: str = "512MB",
    include_entity_index: bool = True,
    use_cache: bool = True,
) -> duckdb.DuckDBPyConnection:
    """Create (or borrow a cursor from a cached) locked in-memory DuckDB with row-filtered copies and DETACH.

    Security invariant: `enable_external_access=false` does NOT detach already-attached DBs,
    so we MUST explicitly `DETACH _dm_rls_src` and verify `PRAGMA database_list` contains ONLY `memory`
    before locking configuration and handing the connection to the Agent.
    """
    if use_cache:
        return get_rls_cache().acquire_cursor(
            role_duckdb_path,
            row_filters=row_filters,
            include_entity_index=include_entity_index,
            builder_fn=lambda: _build_ephemeral_rls_connection(
                role_duckdb_path,
                row_filters=row_filters,
                memory_limit=memory_limit,
                include_entity_index=include_entity_index,
            ),
        )
    return _build_ephemeral_rls_connection(
        role_duckdb_path,
        row_filters=row_filters,
        memory_limit=memory_limit,
        include_entity_index=include_entity_index,
    )


def _build_ephemeral_rls_connection(
    role_duckdb_path: Path,
    *,
    row_filters: dict[str, list[str]],
    memory_limit: str = "512MB",
    include_entity_index: bool = True,
) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    esc_src = str(role_duckdb_path.resolve()).replace("'", "''")
    try:
        con.execute(f"ATTACH '{esc_src}' AS _dm_rls_src (READ_ONLY);")
        base_tables = [
            str(r[0])
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog = '_dm_rls_src' AND table_schema = 'main' AND table_type = 'BASE TABLE'"
            ).fetchall()
        ]
        dedup_views = [
            str(r[0])
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog = '_dm_rls_src' AND table_schema = 'main' AND starts_with(table_name, '_dm_dedup_')"
            ).fetchall()
        ]

        for t in base_tables:
            qt = '"' + t.replace('"', '""') + '"'
            if t == "_dm_entity_index":
                # Re-filtered below against only visible rows to prevent cross-branch entity leakage
                con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt} WHERE 1=0;")
                continue
            if t.startswith("_dm_"):
                con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt};")
                continue
            cols = {
                str(r[0])
                for r in con.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_catalog = '_dm_rls_src' AND table_schema = 'main' AND table_name = ?",
                    [t],
                ).fetchall()
            }
            where_parts: list[str] = []
            for fcol, fvals in row_filters.items():
                if fcol in cols and fvals:
                    qf = '"' + fcol.replace('"', '""') + '"'
                    esc_vals = ", ".join("'" + str(v).replace("'", "''") + "'" for v in fvals)
                    where_parts.append(f"{qf} IN ({esc_vals})")
            # Fail-closed for unscoped marts: if row_filters is active and a mart_* table
            # lacks every row_filter column, omit it so branch users cannot read org-wide totals.
            if row_filters and t.startswith("mart_") and not where_parts:
                continue
            where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
            con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt}{where_sql};")

        # Populate _dm_entity_index strictly from values present in the row-filtered tables
        # (skipped for 0-LLM Dashboard/Direct SQL batches that never call resolve_entity).
        if include_entity_index and "_dm_entity_index" in base_tables:
            idx_cols = [
                (str(r[0]), str(r[1]))
                for r in con.execute(
                    "SELECT DISTINCT table_name, column_name FROM _dm_rls_src._dm_entity_index"
                ).fetchall()
            ]
            local_tables = {
                str(r[0])
                for r in con.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_catalog = 'memory' AND table_schema = 'main' AND table_type = 'BASE TABLE'"
                ).fetchall()
            }
            for tname, cname in idx_cols:
                if tname not in local_tables:
                    continue
                qt = '"' + tname.replace('"', '""') + '"'
                qc = '"' + cname.replace('"', '""') + '"'
                con.execute(
                    f"""
                    INSERT INTO _dm_entity_index
                    SELECT src.*
                    FROM _dm_rls_src._dm_entity_index src
                    WHERE src.table_name = ? AND src.column_name = ?
                      AND src.raw_value IN (
                          SELECT DISTINCT CAST({qc} AS VARCHAR) FROM {qt} WHERE {qc} IS NOT NULL
                      )
                    """,
                    [tname, cname],
                )

        for dv in dedup_views:
            base_t = dv.removeprefix("_dm_dedup_")
            if base_t in base_tables:
                qdv = '"' + dv.replace('"', '""') + '"'
                qbt = '"' + base_t.replace('"', '""') + '"'
                cols = [
                    str(r[1])
                    for r in con.execute(f"PRAGMA table_info({qbt})").fetchall()
                    if not str(r[1]).startswith("_dm_")
                ]
                if cols:
                    csql = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
                    con.execute(f"CREATE VIEW {qdv} AS SELECT DISTINCT {csql} FROM {qbt};")

        # Mandatory DETACH + verification BEFORE locking configuration!
        con.execute("DETACH _dm_rls_src;")
        attached = [str(r[1]) for r in con.execute("PRAGMA database_list;").fetchall()]
        if attached != ["memory"]:
            raise RuntimeError(f"RLS isolation invariant violated: attached databases={attached}")

        con.execute(f"SET memory_limit='{memory_limit}';")
        con.execute("SET threads=2;")
        con.execute("SET enable_external_access=false;")
        con.execute("SET lock_configuration=true;")
        return con
    except Exception:
        con.close()
        raise


def readonly_duckdb_config(memory_limit: str = "512MB") -> dict[str, Any]:
    """Canonical locked read-only DuckDB config shared across all concurrent connections to the same DB file."""
    return {
        "memory_limit": memory_limit,
        "threads": 2,
        "enable_external_access": "false",
        "lock_configuration": "true",
    }


def execute_duckdb_readonly(
    gold_duckdb_path: Path,
    sql: str,
    *,
    max_rows_return: int = 50,
    memory_limit: str = "512MB",
    timeout_s: float = 8.0,
    row_filters: dict[str, list[str]] | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> SandboxResult:
    """Execute validated read-only SQL against a tenant's Gold DuckDB snapshot (or detached RLS copy) with hard timeout."""
    owns_con = connection is None
    if connection is not None:
        con = connection
    elif row_filters:
        con = create_ephemeral_rls_connection(
            gold_duckdb_path, row_filters=row_filters, memory_limit=memory_limit
        )
    else:
        con = duckdb.connect(
            str(gold_duckdb_path),
            read_only=True,
            config=readonly_duckdb_config(memory_limit),
        )
    timed_out = threading.Event()

    def _interrupt() -> None:
        timed_out.set()
        try:
            con.interrupt()
        except Exception:
            pass

    timer = threading.Timer(timeout_s, _interrupt)
    timer.daemon = True
    timer.start()
    try:
        cur = con.execute(sql)
        cols = [d[0] for d in (cur.description or [])]
        all_rows = cur.fetchall()
        total = len(all_rows)
        truncated = total > max_rows_return
        if truncated:
            head_n = min(20, max_rows_return)
            tail_n = min(5, max(0, max_rows_return - head_n))
            kept = list(all_rows[:head_n]) + (list(all_rows[-tail_n:]) if tail_n else [])
        else:
            kept = list(all_rows)
        serialized_rows = [
            [v.isoformat() if hasattr(v, "isoformat") else v for v in r] for r in kept
        ]
        return SandboxResult(
            ok=True,
            columns=cols,
            rows=serialized_rows,
            total_rows=total,
            truncated=truncated,
        )
    except Exception as exc:
        if timed_out.is_set():
            return SandboxResult(
                ok=False,
                error=f"SQLTimeoutError: query exceeded {timeout_s:.1f}s limit and was interrupted.",
            )
        return SandboxResult(ok=False, error=f"{type(exc).__name__}: {exc}")
    finally:
        timer.cancel()
        if owns_con:
            con.close()


def _validate_python_ast(code: str) -> list[str]:
    """Static AST security guard before launching Python sandbox subprocess."""
    errors: list[str] = []
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        return [f"Python syntax error: {exc}"]

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_mod = alias.name.split(".")[0]
                if root_mod in _FORBIDDEN_IMPORTS:
                    errors.append(f"Forbidden import '{alias.name}' blocked in sandbox.")
        elif isinstance(node, ast.ImportFrom):
            root_mod = (node.module or "").split(".")[0]
            if root_mod in _FORBIDDEN_IMPORTS:
                errors.append(f"Forbidden import from '{node.module}' blocked in sandbox.")
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in _FORBIDDEN_CALLS:
                errors.append(f"Forbidden builtin call '{node.func.id}()' blocked in sandbox.")
            elif isinstance(node.func, ast.Attribute) and node.func.attr in _FORBIDDEN_ATTR_CALLS:
                errors.append(f"Forbidden I/O method '.{node.func.attr}()' blocked in sandbox.")
        elif isinstance(node, ast.Attribute):
            if node.attr.startswith("__") and node.attr.endswith("__"):
                errors.append(f"Forbidden dunder attribute access '{node.attr}' blocked in sandbox.")
            elif node.attr in _FORBIDDEN_ATTR_CALLS:
                errors.append(f"Forbidden I/O attribute '.{node.attr}' blocked in sandbox.")
    return errors


_RUNNER_HARNESS = r"""
import json, sys, io, os, contextlib, math, statistics, datetime, collections, itertools, decimal, re
import duckdb

from datamate.agent.tools.rls_cache import get_rls_cache
try:
    import numpy as np
except ImportError:
    np = None
try:
    import pandas as pd
except ImportError:
    pd = None

payload = json.loads(sys.stdin.read())
db_path = payload["db_path"]
code = payload["code"]
as_of_date = payload["as_of_date"]
row_filters = payload.get("row_filters") or {}
state_dir = payload.get("state_dir")

if row_filters:
    con = duckdb.connect(":memory:")
    esc_src = str(db_path).replace("'", "''")
    con.execute(f"ATTACH '{esc_src}' AS _dm_rls_src (READ_ONLY);")
    base_tables = [
        str(r[0])
        for r in con.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_catalog = '_dm_rls_src' AND table_schema = 'main' AND table_type = 'BASE TABLE'"
        ).fetchall()
    ]
    for t in base_tables:
        qt = '"' + t.replace('"', '""') + '"'
        if t.startswith("_dm_"):
            if t == "_dm_entity_index":
                con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt} WHERE 1=0;")
            else:
                con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt};")
            continue
        cols = {
            str(r[0])
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_catalog = '_dm_rls_src' AND table_schema = 'main' AND table_name = ?",
                [t],
            ).fetchall()
        }
        wparts = []
        for fcol, fvals in row_filters.items():
            if fcol in cols and fvals:
                qf = '"' + fcol.replace('"', '""') + '"'
                evals = ", ".join("'" + str(v).replace("'", "''") + "'" for v in fvals)
                wparts.append(f"{qf} IN ({evals})")
        if t.startswith("mart_") and not wparts:
            continue
        wsql = f" WHERE {' AND '.join(wparts)}" if wparts else ""
        con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _dm_rls_src.{qt}{wsql};")
    con.execute("DETACH _dm_rls_src;")
    if [str(r[1]) for r in con.execute("PRAGMA database_list;").fetchall()] != ["memory"]:
        raise RuntimeError("RLS isolation violated inside Python sandbox")
    con.execute("SET memory_limit='512MB';")
    con.execute("SET threads=2;")
    con.execute("SET enable_external_access=false;")
    con.execute("SET lock_configuration=true;")
else:
    con = duckdb.connect(
        db_path,
        read_only=True,
        config={
            "memory_limit": "512MB",
            "threads": 2,
            "enable_external_access": "false",
            "lock_configuration": "true",
        },
    )

# Stateful scratchpad within a single Agent turn (pickle-free: JSON STATE + Parquet DataFrames)
STATE = {}
_saved_dfs = {}
if state_dir and os.path.isdir(state_dir):
    _state_json = os.path.join(state_dir, "state.json")
    if os.path.isfile(_state_json):
        with open(_state_json, "r", encoding="utf-8") as _sf:
            STATE = json.load(_sf)
    if pd is not None:
        for _fn in sorted(os.listdir(state_dir)):
            if _fn.startswith("df_") and _fn.endswith(".parquet"):
                _name = _fn[3:-8]
                _saved_dfs[_name] = pd.read_parquet(os.path.join(state_dir, _fn))

def _safe_name(name):
    if not isinstance(name, str) or not re.match(r"^[A-Za-z_][A-Za-z0-9_]{0,48}$", name):
        raise ValueError(f"Invalid scratchpad variable name: {name!r}")
    return name

def save_df(name, df):
    if pd is None or not isinstance(df, pd.DataFrame):
        raise TypeError("save_df requires a pandas DataFrame.")
    nm = _safe_name(name)
    _saved_dfs[nm] = df
    if state_dir:
        os.makedirs(state_dir, exist_ok=True)
        df.to_parquet(os.path.join(state_dir, f"df_{nm}.parquet"), index=False)

def load_df(name):
    nm = _safe_name(name)
    if nm not in _saved_dfs:
        raise KeyError(f"Saved DataFrame {nm!r} not found. Available: {sorted(_saved_dfs.keys())}")
    return _saved_dfs[nm].copy()

def query_df(sql):
    if pd is None:
        raise RuntimeError("pandas is not available in sandbox.")
    return con.execute(sql).df()

class _SafeResultProxy:
    def __init__(self, cur):
        self._cur = cur
    def fetchone(self):
        return self._cur.fetchone()
    def fetchall(self):
        return self._cur.fetchall()
    def fetchmany(self, size=1):
        return self._cur.fetchmany(size)
    def df(self):
        return self._cur.df()
    @property
    def description(self):
        return self._cur.description

class _SafeDuckDBProxy:
    # Runs DuckDB calls in harness globals so DuckDB C-API internal imports succeed.
    def __init__(self, inner):
        self._inner = inner
    def execute(self, sql, params=None):
        cur = self._inner.execute(sql, params) if params is not None else self._inner.execute(sql)
        return _SafeResultProxy(cur)
    def sql(self, sql):
        return self._inner.sql(sql)

_ALLOWED_IMPORT_MODULES = {
    "pandas": pd,
    "numpy": np,
    "math": math,
    "statistics": statistics,
    "datetime": datetime,
    "collections": collections,
    "itertools": itertools,
    "decimal": decimal,
    "re": re,
    "json": json,
}

def _safe_import(name, globals=None, locals=None, fromlist=(), level=0):
    if level != 0:
        raise ImportError("Relative imports are blocked in sandbox.")
    parts = str(name).split(".")
    root = parts[0]
    mod = _ALLOWED_IMPORT_MODULES.get(root)
    if mod is None:
        raise ImportError(f"Import '{name}' is blocked in sandbox.")
    if len(parts) == 1:
        return mod
    # Allow strictly non-private, non-I/O submodules already attached to the allowlisted root (e.g. numpy.linalg)
    cur = mod
    for part in parts[1:]:
        if part.startswith("_") or part in ("io", "os", "sys", "testing", "compat"):
            raise ImportError(f"Import '{name}' is blocked in sandbox.")
        cur = getattr(cur, part, None)
        if cur is None:
            raise ImportError(f"Submodule '{name}' is not available in sandbox.")
    return cur if fromlist else mod

safe_builtins = {
    "__import__": _safe_import,
    "abs": abs, "all": all, "any": any, "bool": bool, "chr": chr, "dict": dict, "divmod": divmod,
    "enumerate": enumerate, "filter": filter, "float": float, "format": format, "frozenset": frozenset,
    "int": int, "isinstance": isinstance, "iter": iter, "len": len, "list": list, "map": map,
    "max": max, "min": min, "next": next, "ord": ord, "pow": pow, "print": print, "range": range,
    "repr": repr, "reversed": reversed, "round": round, "set": set, "slice": slice, "sorted": sorted,
    "str": str, "sum": sum, "tuple": tuple, "zip": zip,
    "Exception": Exception, "ValueError": ValueError, "KeyError": KeyError, "TypeError": TypeError,
    "ZeroDivisionError": ZeroDivisionError, "IndexError": IndexError, "NameError": NameError,
    "AttributeError": AttributeError, "RuntimeError": RuntimeError, "StopIteration": StopIteration,
    "AssertionError": AssertionError,
}

env = {
    "__builtins__": safe_builtins,
    "con": _SafeDuckDBProxy(con),
    "query_df": query_df,
    "save_df": save_df,
    "load_df": load_df,
    "STATE": STATE,
    "DFS": _saved_dfs,
    "as_of_date": as_of_date,
    "pd": pd,
    "np": np,
    "math": math,
    "statistics": statistics,
    "datetime": datetime,
    "collections": collections,
    "itertools": itertools,
    "decimal": decimal,
    "re": re,
    "json": json,
    "RESULT": None,
    "CHARTS": [],
}

def _default(o):
    if hasattr(o, "isoformat"):
        return o.isoformat()
    if isinstance(o, decimal.Decimal):
        return float(o)
    if np is not None and isinstance(o, (np.integer,)):
        return int(o)
    if np is not None and isinstance(o, (np.floating,)):
        return None if (math.isnan(float(o)) or math.isinf(float(o))) else float(o)
    if np is not None and isinstance(o, np.ndarray):
        return o.tolist()
    if pd is not None and isinstance(o, pd.DataFrame):
        return o.head(50).to_dict(orient="records")
    if pd is not None and isinstance(o, pd.Series):
        return o.head(50).to_dict()
    return str(o)

buf = io.StringIO()
try:
    with contextlib.redirect_stdout(buf):
        exec(compile(code, "<datamate_sandbox>", "exec"), env, env)
    if state_dir:
        os.makedirs(state_dir, exist_ok=True)
        with open(os.path.join(state_dir, "state.json"), "w", encoding="utf-8") as _sf:
            json.dump(env.get("STATE") or {}, _sf, ensure_ascii=False, default=_default)
    charts_raw = env.get("CHARTS")
    charts_out = charts_raw if isinstance(charts_raw, list) else []
    saved_keys = sorted(list((env.get("STATE") or {}).keys()) + [f"df:{k}" for k in _saved_dfs.keys()])
    out = {
        "ok": True,
        "stdout": buf.getvalue()[:4000],
        "result_value": env.get("RESULT"),
        "charts": charts_out[:6],
        "saved_vars": saved_keys,
    }
except Exception as exc:
    out = {"ok": False, "stdout": buf.getvalue()[:2000], "error": f"{type(exc).__name__}: {exc}"}
finally:
    con.close()

sys.stdout.write(json.dumps(out, ensure_ascii=False, default=_default))
"""


def execute_python_sandbox(
    gold_duckdb_path: Path,
    code: str,
    *,
    as_of_date: str,
    timeout_s: float = 15.0,
    row_filters: dict[str, list[str]] | None = None,
    state_dir: Path | None = None,
    _force_local: bool = False,
) -> SandboxResult:
    """Run analytical Python (`pandas`/`numpy`/`duckdb`) in an isolated sandbox (remote OS container or local subprocess)."""
    import os

    ast_errors = _validate_python_ast(code)
    if ast_errors:
        return SandboxResult(ok=False, error="; ".join(ast_errors))

    remote_url = "" if _force_local else os.getenv("DATAMATE_PYTHON_SANDBOX_URL", "").strip().rstrip("/")
    if remote_url:
        import httpx

        headers = {"Content-Type": "application/json"}
        tok = os.getenv("DATAMATE_SANDBOX_TOKEN", "").strip()
        if tok:
            headers["X-Sandbox-Token"] = tok
        try:
            r = httpx.post(
                f"{remote_url}/v1/execute",
                headers=headers,
                json={
                    "db_path": str(gold_duckdb_path.resolve()),
                    "code": code,
                    "as_of_date": as_of_date,
                    "timeout_s": timeout_s,
                    "row_filters": row_filters or {},
                    "state_dir": str(state_dir.resolve()) if state_dir is not None else None,
                },
                timeout=timeout_s + 5.0,
            )
            r.raise_for_status()
            parsed = r.json()
        except Exception as exc:
            return SandboxResult(ok=False, error=f"RemoteSandboxError: {type(exc).__name__}: {exc}")
        if not parsed.get("ok"):
            return SandboxResult(ok=False, stdout=parsed.get("stdout", ""), error=parsed.get("error", "Unknown error"))
        return SandboxResult(
            ok=True,
            stdout=parsed.get("stdout", ""),
            result_value=parsed.get("result_value"),
            charts=list(parsed.get("charts") or []),
            saved_vars=list(parsed.get("saved_vars") or []),
        )

    payload = json.dumps(
        {
            "db_path": str(gold_duckdb_path.resolve()),
            "code": code,
            "as_of_date": as_of_date,
            "row_filters": row_filters or {},
            "state_dir": str(state_dir.resolve()) if state_dir is not None else None,
        },
        ensure_ascii=False,
    )
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _RUNNER_HARNESS],
            input=payload,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired:
        return SandboxResult(ok=False, error=f"SandboxTimeoutError: exceeded {timeout_s}s limit.")
    except Exception as exc:
        return SandboxResult(ok=False, error=f"SandboxLaunchError: {exc}")

    if proc.returncode != 0:
        err_tail = (proc.stderr or "").strip().splitlines()[-3:]
        return SandboxResult(ok=False, error=" | ".join(err_tail) or f"Exit code {proc.returncode}")

    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return SandboxResult(ok=False, error="Sandbox returned non-JSON output.")

    if not parsed.get("ok"):
        return SandboxResult(ok=False, stdout=parsed.get("stdout", ""), error=parsed.get("error", "Unknown error"))
    return SandboxResult(
        ok=True,
        stdout=parsed.get("stdout", ""),
        result_value=parsed.get("result_value"),
        charts=list(parsed.get("charts") or []),
        saved_vars=list(parsed.get("saved_vars") or []),
    )
