"""Unit tests for SQL AST Guard, Deterministic Time Resolver, and Isolated Python Sandbox."""

from __future__ import annotations

from pathlib import Path

import duckdb

from datamate.agent.tools.sandbox import execute_python_sandbox
from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.tools.time_resolver import SolarLunarCalendar, resolve_time_window


def test_sql_ast_guard_blocks_mutations_external_files_and_warns_fanout():
    allowed = {"hoa_don", "chi_tiet_hoa_don", "thanh_toan"}
    fanout = {("chi_tiet_hoa_don", "thanh_toan")}

    # Valid read-only query
    ok = validate_readonly_duckdb_sql(
        "SELECT ma_hoa_don, SUM(thanh_tien) FROM chi_tiet_hoa_don GROUP BY 1",
        allowed_tables=allowed,
        fanout_pairs=fanout,
    )
    assert ok.valid is True
    assert ok.tables_used == ["chi_tiet_hoa_don"]
    assert ok.warnings == []

    # Blocks DDL/DML, stacked queries, external file read, and unauthorized tables
    assert not validate_readonly_duckdb_sql("DROP TABLE hoa_don", allowed_tables=allowed).valid
    assert not validate_readonly_duckdb_sql("SELECT 1; SELECT 2", allowed_tables=allowed).valid
    assert not validate_readonly_duckdb_sql("SELECT * FROM read_csv('/etc/passwd')").valid
    assert not validate_readonly_duckdb_sql("SELECT * FROM secret_other_tenant", allowed_tables=allowed).valid

    # Emits fan-out warning when summing over a many-to-many join
    warn_res = validate_readonly_duckdb_sql(
        "SELECT SUM(ct.thanh_tien) FROM chi_tiet_hoa_don ct JOIN thanh_toan tt ON ct.ma_hoa_don = tt.ma_hoa_don",
        allowed_tables=allowed,
        fanout_pairs=fanout,
    )
    assert warn_res.valid is True
    assert len(warn_res.warnings) == 1
    assert "Fan-out risk" in warn_res.warnings[0]


def test_deterministic_vietnamese_time_resolver():
    # 2026-03-04 is Wednesday -> this_week starts Monday 2026-03-02; last_week is 2026-02-23..2026-03-01
    w_this = resolve_time_window(intent="this_week", as_of_date="2026-03-04")
    assert (w_this.start_date, w_this.end_date) == ("2026-03-02", "2026-03-04")

    w_last = resolve_time_window(intent="last_week", as_of_date="2026-03-04")
    assert (w_last.start_date, w_last.end_date) == ("2026-02-23", "2026-03-01")

    # MTD on March 31 compares to Feb 1..Feb 28 (clamped!)
    w_mtd = resolve_time_window(intent="this_month_mtd", as_of_date="2026-03-31")
    assert (w_mtd.start_date, w_mtd.end_date) == ("2026-03-01", "2026-03-31")
    assert (w_mtd.comparison_start, w_mtd.comparison_end) == ("2026-02-01", "2026-02-28")

    # Month without year after as_of -> previous year
    w_oct = resolve_time_window(intent="month", as_of_date="2026-03-04", month=10)
    assert (w_oct.start_date, w_oct.end_date) == ("2025-10-01", "2025-10-31")

    # Tết solar-lunar resolution via SolarLunarCalendar
    cal = SolarLunarCalendar(
        [
            {"date": "2026-02-10", "lunar_year": "2025", "lunar_month": "12", "lunar_day": "23", "lunar_leap": "false"},
            {"date": "2026-02-26", "lunar_year": "2026", "lunar_month": "1", "lunar_day": "10", "lunar_leap": "false"},
        ]
    )
    w_tet = resolve_time_window(intent="tet", as_of_date="2026-03-04", year=2026, calendar=cal)
    assert (w_tet.start_date, w_tet.end_date) == ("2026-02-10", "2026-02-26")
    # 17-day Tết window -> 17-day pre-Tết comparison: 2026-01-24 .. 2026-02-09
    assert (w_tet.comparison_start, w_tet.comparison_end) == ("2026-01-24", "2026-02-09")


def test_python_sandbox_security_and_execution(tmp_path: Path):
    db_path = tmp_path / "test.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE sales (item VARCHAR, qty INT, rev INT); INSERT INTO sales VALUES ('A', 2, 50000), ('B', 3, 90000);")
    con.close()

    # Blocks dangerous imports, file open, dunder escape
    assert not execute_python_sandbox(db_path, "import os\nRESULT = os.listdir('.')", as_of_date="2026-03-04").ok
    assert not execute_python_sandbox(db_path, "f = open('x.txt', 'w')", as_of_date="2026-03-04").ok
    assert not execute_python_sandbox(db_path, "RESULT = ().__class__.__bases__", as_of_date="2026-03-04").ok

    # Executes legitimate multi-step DuckDB query in isolated subprocess
    ok = execute_python_sandbox(
        db_path,
        "rows = con.execute('SELECT SUM(rev) FROM sales').fetchone()\nRESULT = int(rows[0])",
        as_of_date="2026-03-04",
    )
    assert ok.ok is True
    assert ok.result_value == 140000

    # Enforces timeout on infinite loop
    tmo = execute_python_sandbox(db_path, "while True: pass", as_of_date="2026-03-04", timeout_s=1.0)
    assert tmo.ok is False
    assert "Timeout" in (tmo.error or "")
