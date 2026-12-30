"""User-Defined Natural-Language Monitors (Compile-Once to Verified SQL -> Auto-Run 0-LLM on Every Sync -> Investigate on Trigger)."""

from __future__ import annotations

import contextlib
import json
import re
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from pydantic import BaseModel, Field

from datamate.agent.context.builder import build_compact_context_card
from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.tools.sandbox import execute_duckdb_readonly, readonly_duckdb_config
from datamate.infra.llm.client import ModelClient


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class WorkspaceMonitor(BaseModel):
    monitor_id: str = Field(default_factory=lambda: f"mon_{uuid.uuid4().hex[:10]}")
    workspace_id: str
    created_by: str
    name: str
    condition_nl: str
    check_sql: str
    auto_investigate: bool = False
    enabled: bool = True
    last_run_at: str | None = None
    last_snapshot_id: str | None = None
    last_triggered: bool = False
    last_match_count: int = 0
    last_elapsed_ms: float | None = None
    last_columns: list[str] = Field(default_factory=list)
    last_sample_rows: list[list[Any]] = Field(default_factory=list)
    last_error: str | None = None
    last_investigation_summary: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)


class MonitorStore:
    """Workspace-scoped SQLite WAL store for user-defined NL monitors & latest evaluation snapshots."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(self.db_path, timeout=30.0)
        con.row_factory = sqlite3.Row
        try:
            con.execute("PRAGMA synchronous=NORMAL;")
            con.execute("PRAGMA busy_timeout=30000;")
            with con:
                yield con
        finally:
            con.close()

    def _init_schema(self) -> None:
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL;")
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS workspace_monitors (
                    monitor_id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    name TEXT NOT NULL,
                    condition_nl TEXT NOT NULL,
                    check_sql TEXT NOT NULL,
                    auto_investigate INTEGER NOT NULL DEFAULT 0,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    last_run_at TEXT,
                    last_snapshot_id TEXT,
                    last_triggered INTEGER NOT NULL DEFAULT 0,
                    last_match_count INTEGER NOT NULL DEFAULT 0,
                    last_elapsed_ms REAL,
                    last_columns_json TEXT NOT NULL DEFAULT '[]',
                    last_sample_rows_json TEXT NOT NULL DEFAULT '[]',
                    last_error TEXT,
                    last_investigation_summary TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_mon_ws ON workspace_monitors (workspace_id, created_at DESC);
                """
            )

    def save_monitor(self, mon: WorkspaceMonitor) -> WorkspaceMonitor:
        now = _utc_now_iso()
        with self._connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO workspace_monitors (
                    monitor_id, workspace_id, created_by, name, condition_nl, check_sql,
                    auto_investigate, enabled, last_run_at, last_snapshot_id, last_triggered,
                    last_match_count, last_elapsed_ms, last_columns_json, last_sample_rows_json,
                    last_error, last_investigation_summary, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    mon.monitor_id,
                    mon.workspace_id,
                    mon.created_by,
                    mon.name[:160],
                    mon.condition_nl[:1000],
                    mon.check_sql,
                    1 if mon.auto_investigate else 0,
                    1 if mon.enabled else 0,
                    mon.last_run_at,
                    mon.last_snapshot_id,
                    1 if mon.last_triggered else 0,
                    int(mon.last_match_count),
                    mon.last_elapsed_ms,
                    json.dumps(mon.last_columns, ensure_ascii=False),
                    json.dumps(mon.last_sample_rows, ensure_ascii=False, default=str),
                    mon.last_error,
                    mon.last_investigation_summary,
                    mon.created_at,
                    now,
                ),
            )
        return mon.model_copy(update={"updated_at": now})

    def list_monitors(self, workspace_id: str) -> list[WorkspaceMonitor]:
        with self._connect() as con:
            rows = con.execute(
                "SELECT * FROM workspace_monitors WHERE workspace_id = ? ORDER BY created_at DESC",
                (workspace_id,),
            ).fetchall()
        return [self._decode(r) for r in rows]

    def get_monitor(self, workspace_id: str, monitor_id: str) -> WorkspaceMonitor | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT * FROM workspace_monitors WHERE workspace_id = ? AND monitor_id = ?",
                (workspace_id, monitor_id),
            ).fetchone()
        return self._decode(row) if row else None

    def delete_monitor(self, workspace_id: str, monitor_id: str) -> bool:
        with self._connect() as con:
            cur = con.execute(
                "DELETE FROM workspace_monitors WHERE workspace_id = ? AND monitor_id = ?",
                (workspace_id, monitor_id),
            )
            return cur.rowcount > 0

    @staticmethod
    def _decode(r: sqlite3.Row) -> WorkspaceMonitor:
        return WorkspaceMonitor(
            monitor_id=str(r["monitor_id"]),
            workspace_id=str(r["workspace_id"]),
            created_by=str(r["created_by"]),
            name=str(r["name"]),
            condition_nl=str(r["condition_nl"]),
            check_sql=str(r["check_sql"]),
            auto_investigate=bool(r["auto_investigate"]),
            enabled=bool(r["enabled"]),
            last_run_at=r["last_run_at"],
            last_snapshot_id=r["last_snapshot_id"],
            last_triggered=bool(r["last_triggered"]),
            last_match_count=int(r["last_match_count"] or 0),
            last_elapsed_ms=r["last_elapsed_ms"],
            last_columns=json.loads(r["last_columns_json"] or "[]"),
            last_sample_rows=json.loads(r["last_sample_rows_json"] or "[]"),
            last_error=r["last_error"],
            last_investigation_summary=r["last_investigation_summary"],
            created_at=str(r["created_at"]),
            updated_at=str(r["updated_at"]),
        )


def _extract_json_obj(text: str) -> dict[str, Any] | None:
    if not text:
        return None
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    cand = m.group(1) if m else text.strip()
    try:
        obj = json.loads(cand)
        return obj if isinstance(obj, dict) else None
    except Exception:
        s, e = cand.find("{"), cand.rfind("}")
        if s != -1 and e > s:
            try:
                obj = json.loads(cand[s : e + 1])
                return obj if isinstance(obj, dict) else None
            except Exception:
                return None
    return None


def _list_tables(db_path: Path) -> set[str]:
    import duckdb

    con = duckdb.connect(str(db_path), read_only=True, config=readonly_duckdb_config())
    try:
        return {
            str(r[0]).lower()
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
    finally:
        con.close()


def compile_nl_monitor(
    *,
    condition_nl: str,
    db_path: Path,
    model_client: ModelClient,
    as_of_date: str | None = None,
) -> dict[str, Any]:
    """Compile a shop owner's Vietnamese/English alert rule ONCE into a validated, dry-run DuckDB Check SQL.

    Convention: The check SQL MUST return 0 rows when everything is normal, and >= 1 rows listing
    the specific offending entities/periods/metrics when the alert condition is triggered.
    """
    card = build_compact_context_card(db_path, max_chars=9000)
    allowed_tables = _list_tables(db_path)

    sys_prompt = (
        "Bạn là trình biên dịch Quy tắc Theo dõi Dữ liệu (Monitor Compiler) cho DuckDB.\n"
        "Nhiệm vụ: chuyển yêu cầu theo dõi bằng ngôn ngữ tự nhiên của chủ cửa hàng thành ĐÚNG 1 câu `SELECT` DuckDB đọc-duy-nhất.\n"
        "QUY ƯỚC BẮT BUỘC:\n"
        "- Câu SQL phải trả về **0 dòng** khi mọi thứ bình thường, và trả về **>= 1 dòng** liệt kê cụ thể các đối tượng/kỳ/sản phẩm/chi nhánh VI PHẠM điều kiện cảnh báo (tối đa `LIMIT 50`).\n"
        "- Dùng đúng tên bảng và tên cột trong DATABASE CONTEXT. Dùng `NULLIF(den, 0)` khi chia.\n"
        "- QUAN TRỌNG (Canh dữ liệu tương lai): Monitor dùng để theo dõi liên tục khi có dữ liệu mới đổ về. "
        "Miễn là **tên bảng và tên cột cần thiết ĐÃ TỒN TẠI** trong DATABASE CONTEXT, hãy LUÔN đặt `feasible: true` và sinh SQL kiểm tra hợp lệ — "
        "KỂ CẢ KHI giá trị cụ thể (ví dụ `'returned'`, `'cancelled'`, số âm, giá vốn > doanh thu) HIỆN TẠI chưa xuất hiện trong các dòng đang có (khi chạy thử sẽ trả 0 dòng là hoàn toàn bình thường).\n"
        "- Chỉ đặt `feasible: false` khi thiếu hẳn BẢNG hoặc CỘT cần thiết trong schema.\n"
        'Trả về DUY NHẤT JSON: {"feasible": true|false, "suggested_name": "<tên ngắn gọn tiếng Việt>", "check_sql": "<DuckDB SELECT hoặc null>", "reason": "<giải thích ngắn>"}\n\n'
        f"DATABASE CONTEXT:\n{card}"
    )

    messages: list[dict[str, Any]] = [
        {"role": "system", "content": sys_prompt},
        {
            "role": "user",
            "content": f"as_of_date={as_of_date or 'latest'}\nĐiều kiện cần theo dõi: {condition_nl.strip()}",
        },
    ]

    last_err = ""
    for attempt in range(2):
        turn = model_client.chat(messages, temperature=0.0, max_tokens=1024)
        parsed = _extract_json_obj(turn.content or "")
        if not parsed:
            last_err = "LLM không trả về JSON hợp lệ khi biên dịch Monitor."
            if attempt == 0:
                messages.append({"role": "assistant", "content": turn.content or ""})
                messages.append({"role": "user", "content": f"Lỗi: {last_err}. Hãy trả về DUY NHẤT một khối JSON hợp lệ."})
                continue
            raise ValueError(last_err)
        if not parsed.get("feasible", False) or not parsed.get("check_sql"):
            raise ValueError(str(parsed.get("reason") or "Dữ liệu hiện có chưa đủ cột để theo dõi điều kiện này."))

        raw_sql = str(parsed["check_sql"]).strip()
        check = validate_readonly_duckdb_sql(raw_sql, allowed_tables=allowed_tables)
        if not check.valid:
            last_err = "SQL biên dịch không hợp lệ: " + "; ".join(check.errors)
            if attempt == 0:
                messages.append({"role": "assistant", "content": turn.content or ""})
                messages.append({"role": "user", "content": f"SQL vừa sinh bị chặn bởi AST guardrail ({last_err}). Hãy sửa lại đúng 1 câu SELECT DuckDB và trả JSON."})
                continue
            raise ValueError(last_err)

        norm_sql = check.normalized_sql or raw_sql
        t0 = time.perf_counter()
        res = execute_duckdb_readonly(db_path, norm_sql, max_rows_return=25, timeout_s=8.0)
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        if not res.ok:
            last_err = f"SQL biên dịch chạy thử bị lỗi: {res.error}"
            if attempt == 0:
                messages.append({"role": "assistant", "content": turn.content or ""})
                messages.append({"role": "user", "content": f"SQL vừa sinh chạy thử DuckDB bị lỗi: {res.error}. Hãy sửa lại cú pháp DuckDB và trả JSON."})
                continue
            raise ValueError(last_err)

        return {
            "feasible": True,
            "suggested_name": str(parsed.get("suggested_name") or condition_nl[:60]).strip(),
            "check_sql": norm_sql,
            "reason": str(parsed.get("reason") or ""),
            "triggered": res.total_rows > 0,
            "match_count": res.total_rows,
            "columns": res.columns,
            "sample_rows": res.rows[:15],
            "elapsed_ms": elapsed_ms,
        }

    raise ValueError(last_err or "Không thể biên dịch Monitor.")


def evaluate_single_monitor(
    *,
    monitor: WorkspaceMonitor,
    store: MonitorStore,
    db_path: Path,
    snapshot_id: str,
    investigate_fn: Callable[[WorkspaceMonitor, list[str], list[list[Any]]], str | None] | None = None,
) -> WorkspaceMonitor:
    """Execute one monitor's check_sql deterministically (0 LLM, ~15ms) and optionally invoke Agent on trigger."""
    allowed = _list_tables(db_path)
    now = _utc_now_iso()
    check = validate_readonly_duckdb_sql(monitor.check_sql, allowed_tables=allowed)
    if not check.valid:
        updated = monitor.model_copy(
            update={
                "last_run_at": now,
                "last_snapshot_id": snapshot_id,
                "last_triggered": False,
                "last_match_count": 0,
                "last_error": "; ".join(check.errors),
            }
        )
        return store.save_monitor(updated)

    t0 = time.perf_counter()
    res = execute_duckdb_readonly(db_path, check.normalized_sql or monitor.check_sql, max_rows_return=25, timeout_s=8.0)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
    if not res.ok:
        updated = monitor.model_copy(
            update={
                "last_run_at": now,
                "last_snapshot_id": snapshot_id,
                "last_triggered": False,
                "last_match_count": 0,
                "last_elapsed_ms": elapsed_ms,
                "last_error": res.error,
            }
        )
        return store.save_monitor(updated)

    triggered = res.total_rows > 0
    inv_summary: str | None = monitor.last_investigation_summary if not triggered else None
    if triggered and investigate_fn is not None:
        try:
            inv_summary = investigate_fn(monitor, res.columns, res.rows[:15])
        except Exception as exc:
            inv_summary = f"Lỗi điều tra tự động: {type(exc).__name__}"

    updated = monitor.model_copy(
        update={
            "last_run_at": now,
            "last_snapshot_id": snapshot_id,
            "last_triggered": triggered,
            "last_match_count": res.total_rows,
            "last_elapsed_ms": elapsed_ms,
            "last_columns": res.columns,
            "last_sample_rows": res.rows[:15],
            "last_error": None,
            "last_investigation_summary": inv_summary,
        }
    )
    return store.save_monitor(updated)


def evaluate_workspace_monitors(
    *,
    workspace_id: str,
    store: MonitorStore,
    db_path: Path,
    snapshot_id: str,
    investigate_fn: Callable[[WorkspaceMonitor, list[str], list[list[Any]]], str | None] | None = None,
) -> list[WorkspaceMonitor]:
    """Run all enabled monitors for a workspace after a new snapshot is published (0 LLM unless triggered + auto_investigate)."""
    monitors = [m for m in store.list_monitors(workspace_id) if m.enabled]
    out: list[WorkspaceMonitor] = []
    for mon in monitors:
        fn = investigate_fn if mon.auto_investigate else None
        out.append(
            evaluate_single_monitor(
                monitor=mon,
                store=store,
                db_path=db_path,
                snapshot_id=snapshot_id,
                investigate_fn=fn,
            )
        )
    return out
