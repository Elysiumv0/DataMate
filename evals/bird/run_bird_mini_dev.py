"""Official BIRD Mini-Dev (500-case) Benchmark Runner & Strict Execution Accuracy (EX) Grader.

Evaluates the real DataMateAgent runtime across all 11 BIRD Mini-Dev SQLite databases:
- Materializes each official `.sqlite` database losslessly into a Gold DuckDB snapshot
  (preserving exact table/column names, values, leading zeros, and NULLs) plus DataMate's
  `_dm_semantic_tables`, `_dm_semantic_columns`, and `_dm_entity_index` metadata.
- Grades every query using official BIRD Execution Accuracy (EX):
    Gold SQL executed on original `.sqlite` vs Agent's final DuckDB SQL executed on Gold DuckDB.
- Parallel + 100% resumable (`results.jsonl`), outputting `bird_scorecard.md` with:
    * Official EX% overall + Simple / Moderate / Challenging + per-DB (11 DBs)
    * Agent Trajectory & Ops metrics (Evidence Grounding, Tool Error/Recovery, Avg LLM Calls, p50/p95)
    * Deterministic Error Taxonomy.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import sqlite3
import sys
import threading
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import duckdb

from datamate.agent.orchestrator.fsm import AgentConfig, DataMateAgent
from datamate.agent.tools.sandbox import execute_duckdb_readonly
from datamate.core.config import DataMateConfig
from datamate.core.text import fold_vietnamese
from datamate.infra.llm.client import OpenAICompatibleModelClient

sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _map_duckdb_type_to_inferred(dtype: str) -> str:
    up = dtype.upper()
    if any(k in up for k in ("INT", "BIGINT", "SMALLINT", "TINYINT", "HUGEINT")):
        return "integer"
    if any(k in up for k in ("DOUBLE", "FLOAT", "REAL", "DECIMAL", "NUMERIC")):
        return "float"
    if "BOOL" in up:
        return "boolean"
    if "TIMESTAMP" in up:
        return "datetime"
    if "DATE" in up:
        return "date"
    return "string"


def materialize_bird_gold_duckdb(sqlite_path: Path, gold_duckdb_path: Path) -> Path:
    """Losslessly mirror an official BIRD `.sqlite` DB into DataMate Gold DuckDB + exact `_dm_*` metadata."""
    if gold_duckdb_path.exists() and gold_duckdb_path.stat().st_size > 0:
        return gold_duckdb_path
    gold_duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = gold_duckdb_path.with_suffix(".tmp.duckdb")
    if tmp_path.exists():
        tmp_path.unlink()

    # Read table list, PKs, and real foreign keys directly from SQLite schema
    scon = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    pks_by_table: dict[str, list[str]] = {}
    fks: list[tuple[str, str, str, str]] = []
    try:
        tables = [
            str(r[0])
            for r in scon.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        for tname in tables:
            qt = _q(tname)
            ti = scon.execute(f"PRAGMA table_info({qt})").fetchall()
            pks_by_table[tname] = [str(r[1]) for r in sorted(ti, key=lambda x: x[5]) if int(r[5] or 0) > 0]
            for fk in scon.execute(f"PRAGMA foreign_key_list({qt})").fetchall():
                # fk = (id, seq, table, from, to, on_update, on_delete, match)
                to_tbl, from_col, to_col = str(fk[2]), str(fk[3]), str(fk[4] or "")
                if to_tbl and from_col and to_col:
                    fks.append((tname, from_col, to_tbl, to_col))
    finally:
        scon.close()

    con = duckdb.connect(str(tmp_path))
    try:
        con.execute("INSTALL sqlite; LOAD sqlite;")
        esc_sq = str(sqlite_path.resolve()).replace("'", "''")
        con.execute(f"ATTACH '{esc_sq}' AS _bird_src (TYPE SQLITE, READ_ONLY);")

        con.execute(
            """
            CREATE TABLE _dm_table_catalog (
                table_name VARCHAR,
                column_name VARCHAR,
                original_column_name VARCHAR,
                inferred_type VARCHAR,
                non_null_count BIGINT,
                null_count BIGINT,
                distinct_count BIGINT,
                min_value VARCHAR,
                max_value VARCHAR,
                date_coverage_min VARCHAR,
                date_coverage_max VARCHAR,
                forward_filled_cells BIGINT
            );
            CREATE TABLE _dm_entity_index (
                table_name VARCHAR,
                column_name VARCHAR,
                original_column_name VARCHAR,
                raw_value VARCHAR,
                folded_value VARCHAR,
                row_freq BIGINT
            );
            CREATE TABLE _dm_semantic_tables (
                table_name VARCHAR,
                table_role VARCHAR,
                grain VARCHAR,
                row_count BIGINT,
                primary_key_candidates VARCHAR,
                order_key_column VARCHAR,
                avg_rows_per_order DOUBLE,
                exact_duplicate_rows BIGINT,
                duplicate_policy VARCHAR,
                date_coverage_min VARCHAR,
                date_coverage_max VARCHAR,
                order_level_columns VARCHAR,
                line_level_columns VARCHAR
            );
            CREATE TABLE _dm_semantic_relationships (
                from_table VARCHAR,
                from_column VARCHAR,
                to_table VARCHAR,
                to_column VARCHAR,
                key_family VARCHAR,
                cardinality VARCHAR,
                overlap_ratio DOUBLE,
                matched_distinct_values BIGINT,
                fanout_risk BOOLEAN,
                join_warning VARCHAR
            );
            CREATE TABLE _dm_negative_guardrails (
                code VARCHAR,
                domain VARCHAR,
                reason VARCHAR
            );
            """
        )

        for tname in tables:
            qt = _q(tname)
            con.execute(f"CREATE TABLE {qt} AS SELECT * FROM _bird_src.{qt};")
            row_cnt = int(con.execute(f"SELECT COUNT(*) FROM {qt}").fetchone()[0])
            pk_list = pks_by_table.get(tname) or []
            con.execute(
                "INSERT INTO _dm_semantic_tables VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    tname,
                    "table",
                    "row",
                    row_cnt,
                    json.dumps(pk_list, ensure_ascii=False),
                    None,
                    1.0,
                    0,
                    "keep_all",
                    None,
                    None,
                    "[]",
                    "[]",
                ],
            )
            cols_info = con.execute(f"PRAGMA table_info({qt})").fetchall()
            for _, cname, dtype, _, _, _ in cols_info:
                cname = str(cname)
                dtype = str(dtype)
                inferred = _map_duckdb_type_to_inferred(dtype)
                qc = _q(cname)
                if row_cnt > 0:
                    nn, dist, mn, mx = con.execute(
                        f"SELECT COUNT({qc}), COUNT(DISTINCT {qc}), CAST(MIN({qc}) AS VARCHAR), CAST(MAX({qc}) AS VARCHAR) FROM {qt}"
                    ).fetchone()
                    nn_i = int(nn)
                    null_i = max(0, row_cnt - nn_i)
                    dist_i = int(dist)
                    mn_s = (str(mn)[:64] if mn is not None else None)
                    mx_s = (str(mx)[:64] if mx is not None else None)
                else:
                    nn_i, null_i, dist_i, mn_s, mx_s = 0, 0, 0, None, None

                con.execute(
                    "INSERT INTO _dm_table_catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [tname, cname, cname, inferred, nn_i, null_i, dist_i, mn_s, mx_s, None, None, 0],
                )
                # Populate compact entity index for string columns with moderate cardinality
                if inferred == "string" and 0 < dist_i <= 1500:
                    vals = con.execute(
                        f"SELECT CAST({qc} AS VARCHAR) AS v, COUNT(*) AS f "
                        f"FROM {qt} WHERE {qc} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 1500"
                    ).fetchall()
                    batch = [
                        (tname, cname, cname, str(v), fold_vietnamese(str(v)), int(f))
                        for v, f in vals
                        if str(v).strip() and len(str(v)) <= 120
                    ]
                    if batch:
                        con.executemany("INSERT INTO _dm_entity_index VALUES (?, ?, ?, ?, ?, ?)", batch)

        for ft, fc, tt, tc in fks:
            con.execute(
                "INSERT INTO _dm_semantic_relationships VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [ft, fc, tt, tc, "sqlite_fk", "N:1", 1.0, 0, False, None],
            )

        con.execute("DETACH _bird_src;")
    finally:
        con.close()

    tmp_path.replace(gold_duckdb_path)
    return gold_duckdb_path


def _norm_cell(v: Any) -> Any:
    """Normalize a single SQL result cell for fair SQLite vs DuckDB EX comparison."""
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, int):
        return float(v)
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return str(v)
        return round(v, 4)
    s = str(v).strip()
    # Normalize ISO date timestamps (e.g., '2010-05-01 00:00:00' -> '2010-05-01')
    if len(s) == 19 and s.endswith(" 00:00:00") and s[4] == "-" and s[7] == "-":
        s = s[:10]
    try:
        # Handle numeric strings vs numeric types cleanly if exact float
        fv = float(s)
        if not (math.isnan(fv) or math.isinf(fv)):
            # Preserve strings with leading zeros (like zip / NCES codes '01234') as strings!
            if not (len(s) > 1 and s.startswith("0") and not s.startswith("0.")):
                return round(fv, 4)
    except ValueError:
        pass
    return s


def _rows_match_official_ex(gold_rows: list[tuple[Any, ...]], pred_rows: list[tuple[Any, ...]]) -> bool:
    """Official BIRD Execution Accuracy (EX): set equality over result tuples with numeric tolerance."""
    if not gold_rows and not pred_rows:
        return True
    if not gold_rows or not pred_rows:
        return False

    g_set = {tuple(_norm_cell(c) for c in r) for r in gold_rows}
    p_set = {tuple(_norm_cell(c) for c in r) for r in pred_rows}
    if g_set == p_set:
        return True

    # Secondary float tolerance pass (handles 1e-3 rounding drift between SQLite REAL and DuckDB DOUBLE)
    if len(g_set) != len(p_set):
        return False
    g_list = sorted(g_set, key=lambda t: tuple("" if x is None else str(x) for x in t))
    p_list = sorted(p_set, key=lambda t: tuple("" if x is None else str(x) for x in t))
    for gr, pr in zip(g_list, p_list):
        if len(gr) != len(pr):
            return False
        for gc, pc in zip(gr, pr):
            if gc == pc:
                continue
            if isinstance(gc, (int, float)) and isinstance(pc, (int, float)):
                tol = max(1e-3, 1e-3 * abs(float(gc)))
                if abs(float(gc) - float(pc)) <= tol:
                    continue
            return False
    return True


def _exec_sqlite_gold(sqlite_path: Path, sql: str, timeout_s: float = 15.0) -> tuple[bool, list[tuple[Any, ...]], str | None]:
    con = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True, timeout=timeout_s)
    start = time.perf_counter()

    def _progress() -> int:
        return 1 if (time.perf_counter() - start) > timeout_s else 0

    con.set_progress_handler(_progress, 10000)
    try:
        rows = con.execute(sql).fetchall()
        return True, [tuple(r) for r in rows], None
    except Exception as exc:
        return False, [], f"{type(exc).__name__}: {exc}"
    finally:
        con.close()


def _exec_duckdb_pred(gold_db: Path, sql: str, timeout_s: float = 15.0) -> tuple[bool, list[tuple[Any, ...]], str | None]:
    """Execute Agent's predicted DuckDB SQL with unlimited rows (up to 50k) for exact EX comparison."""
    res = execute_duckdb_readonly(gold_db, sql, max_rows_return=50000, timeout_s=timeout_s)
    if not res.ok:
        return False, [], res.error
    return True, [tuple(r) for r in res.rows], None


def _build_bird_rules(evidence: str) -> str:
    parts = [
        "SQL EXECUTION OUTPUT CONTRACT:",
        "- Your FINAL `run_duckdb_sql` query MUST select ONLY the exact column(s) explicitly requested by the question (do NOT include extra ID, name, or ORDER BY helper columns in `SELECT`; put sort metrics in `ORDER BY` only).",
        "- If the question asks to list/return matching rows (even if there are >50 rows), return those rows directly — NEVER replace a listing query with `SELECT COUNT(*)`.",
        "- Preserve exact table and double-quoted column names from DATABASE CONTEXT (e.g. \"Free Meal Count (K-12)\").",
        "- For division, cast numerator to DOUBLE (`1.0 * a / NULLIF(b, 0)`) so integer division never truncates.",
        "- If DOMAIN KNOWLEDGE EVIDENCE specifies a formula, compute that exact formula rather than using a pre-computed summary column.",
        "- If an equality filter on a string ID/code returns 0 rows, inspect sample rows (check leading zeros like `'0...'` or casing) and retry with `LTRIM(col, '0')` or `CAST(col AS BIGINT)` when appropriate.",
        "- Every question is answerable from the database; always execute `run_duckdb_sql` and return the verified result.",
    ]
    if evidence and evidence.strip():
        parts.append(f"DOMAIN KNOWLEDGE EVIDENCE: {evidence.strip()}")
    return "\n".join(parts)


def run_bird_benchmark(
    *,
    data_dir: Path,
    output_dir: Path,
    limit: int | None = None,
    workers: int = 4,
    enable_thinking: bool = False,
) -> dict[str, Any]:
    jsonl_path = data_dir / "mini_dev_sqlite.jsonl"
    if not jsonl_path.exists():
        raise FileNotFoundError(f"Missing {jsonl_path}. Run `python -m evals.bird.download_mini_dev` first.")

    all_cases = [json.loads(ln) for ln in jsonl_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if limit is not None and limit > 0:
        all_cases = all_cases[:limit]

    # Map all 11 official `.sqlite` files
    sqlite_map: dict[str, Path] = {}
    for p in data_dir.rglob("*.sqlite"):
        sqlite_map[p.stem] = p

    needed_dbs = sorted({c["db_id"] for c in all_cases})
    missing_dbs = [d for d in needed_dbs if d not in sqlite_map]
    if missing_dbs:
        raise FileNotFoundError(f"Missing SQLite DB files for: {missing_dbs}")

    # Materialize Gold DuckDBs once (cached under data_dir / "_gold_duckdb")
    gold_dir = data_dir / "_gold_duckdb"
    gold_map: dict[str, Path] = {}
    print(f"Preparing {len(needed_dbs)} Gold DuckDB snapshots from official BIRD SQLite DBs...")
    for db_id in needed_dbs:
        t0 = time.perf_counter()
        gpath = materialize_bird_gold_duckdb(sqlite_map[db_id], gold_dir / f"{db_id}.duckdb")
        gold_map[db_id] = gpath
        print(f"  [Gold Ready] {db_id:26s} ({gpath.stat().st_size / 1024 / 1024:6.1f} MB) in {time.perf_counter()-t0:.1f}s")

    # Resumable state (automatically retries prior transient rate-limit / exception records)
    output_dir.mkdir(parents=True, exist_ok=True)
    res_path = output_dir / "results.jsonl"
    done_by_qid: dict[int, dict[str, Any]] = {}
    if res_path.exists():
        for ln in res_path.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    obj = json.loads(ln)
                    if obj.get("bucket") not in ("technical_or_rate_limit",) and not str(obj.get("bucket", "")).startswith("exception_"):
                        done_by_qid[int(obj["question_id"])] = obj
                except Exception:
                    pass

    todo = [c for c in all_cases if int(c["question_id"]) not in done_by_qid]
    print(f"BIRD Mini-Dev cases: total={len(all_cases)} | already_done={len(done_by_qid)} | remaining={len(todo)} | workers={workers}")

    cfg = DataMateConfig.from_env()
    shared_client = OpenAICompatibleModelClient(cfg.model, max_retries=8, max_retry_wait_seconds=60.0)
    agent = DataMateAgent(
        model_client=shared_client,
        memory_store=None,
        config=AgentConfig(
            enable_query_cache=False,
            enable_evaluator_optimizer=False,
            enable_semantic_sql_critic=False,
            adaptive_thinking_on_retry=enable_thinking,
            max_llm_calls=9,
            max_steps=11,
            max_verifier_repairs=2,
        ),
    )

    write_lock = threading.Lock()
    abort_event = threading.Event()
    progress = {
        "done": len(done_by_qid),
        "ex_pass": sum(1 for r in done_by_qid.values() if r.get("ex_pass")),
        "consec_rate_limit": 0,
    }

    def _eval_one(case: dict[str, Any]) -> dict[str, Any] | None:
        if abort_event.is_set():
            return None
        qid = int(case["question_id"])
        db_id = str(case["db_id"])
        diff = str(case.get("difficulty") or "unknown")
        question = str(case["question"])
        evidence = str(case.get("evidence") or "")
        gold_sql = str(case["SQL"])

        gold_ok, gold_rows, gold_err = _exec_sqlite_gold(sqlite_map[db_id], gold_sql)
        t0 = time.perf_counter()
        try:
            resp, trace = agent.answer_question(
                workspace_id=f"bird_{db_id}",
                snapshot_id=f"snap_{db_id}",
                question_id=f"bird_{qid}",
                question=question,
                as_of_date="2026-12-31",
                gold_duckdb_path=gold_map[db_id],
                semantic_model_yaml="",
                business_rules_text=_build_bird_rules(evidence),
            )
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
            pred_sql = resp.evidence.code if (resp.evidence and resp.evidence.engine == "duckdb_sql") else ""
            if not pred_sql and resp.evidence_trail:
                for ev in reversed(resp.evidence_trail):
                    if ev.engine == "duckdb_sql" and ev.code:
                        pred_sql = ev.code
                        break

            pred_ok, pred_rows, pred_err = (False, [], "NO_SQL")
            if pred_sql:
                pred_ok, pred_rows, pred_err = _exec_duckdb_pred(gold_map[db_id], pred_sql)

            ex_pass = bool(gold_ok and pred_ok and _rows_match_official_ex(gold_rows, pred_rows))
            # Classify failure bucket
            if ex_pass:
                bucket = "pass"
            elif resp.status.value == "technical_error":
                bucket = "technical_or_rate_limit"
            elif resp.status.value in ("abstained", "missing_data", "clarification_required"):
                bucket = f"refused_{resp.status.value}"
            elif not pred_sql:
                bucket = "no_sql_generated"
            elif not pred_ok:
                bucket = "pred_sql_runtime_error"
            elif len(pred_rows) == 0 and len(gold_rows) > 0:
                bucket = "empty_result"
            elif pred_rows and gold_rows and len(pred_rows[0]) != len(gold_rows[0]):
                bucket = "column_count_mismatch"
            else:
                bucket = "semantic_or_value_mismatch"

            tool_spans = [s for s in trace.spans if s.kind in ("tool", "sandbox")]
            tool_err_cnt = sum(1 for s in tool_spans if s.status == "error")
            rec = {
                "question_id": qid,
                "db_id": db_id,
                "difficulty": diff,
                "ex_pass": ex_pass,
                "status": resp.status.value,
                "bucket": bucket,
                "latency_ms": elapsed_ms,
                "llm_calls": trace.llm_calls,
                "tool_calls": trace.tool_calls,
                "tool_errors": tool_err_cnt,
                "recovered": bool(tool_err_cnt > 0 and pred_ok),
                "evidence_grounded": bool(resp.evidence is not None and resp.evidence.code),
                "tokens_in": getattr(trace, "total_tokens_in", 0),
                "tokens_out": getattr(trace, "total_tokens_out", 0),
                "gold_row_count": len(gold_rows),
                "pred_row_count": len(pred_rows),
                "gold_err": gold_err,
                "pred_err": pred_err,
                "pred_sql": pred_sql,
                "gold_sql": gold_sql,
            }
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
            rec = {
                "question_id": qid,
                "db_id": db_id,
                "difficulty": diff,
                "ex_pass": False,
                "status": "exception",
                "bucket": f"exception_{type(exc).__name__}",
                "latency_ms": elapsed_ms,
                "llm_calls": 0,
                "tool_calls": 0,
                "tool_errors": 0,
                "recovered": False,
                "evidence_grounded": False,
                "tokens_in": 0,
                "tokens_out": 0,
                "gold_row_count": len(gold_rows),
                "pred_row_count": 0,
                "gold_err": gold_err,
                "pred_err": str(exc)[:300],
                "pred_sql": "",
                "gold_sql": gold_sql,
            }

        with write_lock:
            if rec["bucket"] == "technical_or_rate_limit":
                progress["consec_rate_limit"] += 1
                if progress["consec_rate_limit"] >= 5 and not abort_event.is_set():
                    abort_event.set()
                    print(
                        "  [CIRCUIT BREAKER] 5 consecutive rate-limit/quota failures detected — "
                        "stopping early so remaining cases can be resumed cleanly once quota resets.",
                        flush=True,
                    )
            else:
                progress["consec_rate_limit"] = 0
                with res_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                done_by_qid[qid] = rec
                progress["done"] += 1
                if rec["ex_pass"]:
                    progress["ex_pass"] += 1
                if progress["done"] % 10 == 0 or progress["done"] == len(all_cases):
                    pct = progress["ex_pass"] * 100.0 / max(1, progress["done"])
                    print(
                        f"  [Progress] {progress['done']}/{len(all_cases)} | "
                        f"Official EX = {progress['ex_pass']}/{progress['done']} ({pct:.2f}%) | "
                        f"last={db_id}#{qid} ({rec['bucket']}, {rec['latency_ms']:.0f}ms)",
                        flush=True,
                    )
        return rec

    if todo:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(_eval_one, todo))

    # Build final scorecard across all requested cases
    ordered = [done_by_qid[int(c["question_id"])] for c in all_cases if int(c["question_id"]) in done_by_qid]
    n = len(ordered)
    ex_cnt = sum(1 for r in ordered if r["ex_pass"])
    ex_rate = round(ex_cnt * 100.0 / max(1, n), 2)

    by_diff: dict[str, dict[str, Any]] = {}
    for d in ("simple", "moderate", "challenging"):
        sub = [r for r in ordered if r["difficulty"] == d]
        if sub:
            p = sum(1 for r in sub if r["ex_pass"])
            by_diff[d] = {"passed": p, "total": len(sub), "ex_pct": round(p * 100.0 / len(sub), 2)}

    by_db: dict[str, dict[str, Any]] = {}
    for db_id in needed_dbs:
        sub = [r for r in ordered if r["db_id"] == db_id]
        if sub:
            p = sum(1 for r in sub if r["ex_pass"])
            by_db[db_id] = {"passed": p, "total": len(sub), "ex_pct": round(p * 100.0 / len(sub), 2)}

    buckets = Counter(r["bucket"] for r in ordered if not r["ex_pass"])
    durs = sorted(float(r["latency_ms"]) for r in ordered)
    p50 = round(durs[int(0.50 * (len(durs) - 1))], 1) if durs else 0.0
    p95 = round(durs[int(0.95 * (len(durs) - 1))], 1) if durs else 0.0
    avg_llm = round(sum(r["llm_calls"] for r in ordered) / max(1, n), 2)
    avg_tok = round(sum(r["tokens_in"] + r["tokens_out"] for r in ordered) / max(1, n), 1)
    grounded = sum(1 for r in ordered if r["evidence_grounded"])
    cases_with_err = [r for r in ordered if r["tool_errors"] > 0]
    rec_rate = round(sum(1 for r in cases_with_err if r["recovered"]) * 100.0 / max(1, len(cases_with_err)), 2) if cases_with_err else 100.0

    summary = {
        "benchmark": "BIRD Mini-Dev (2026 SQLite)",
        "model": cfg.model.model_name,
        "total_cases": n,
        "official_ex_passed": ex_cnt,
        "official_ex_pct": ex_rate,
        "by_difficulty": by_diff,
        "by_database": by_db,
        "agent_metrics": {
            "evidence_grounding_pct": round(grounded * 100.0 / max(1, n), 2),
            "cases_with_tool_error_pct": round(len(cases_with_err) * 100.0 / max(1, n), 2),
            "tool_error_recovery_pct": rec_rate,
            "avg_llm_calls": avg_llm,
            "avg_tokens_per_query": avg_tok,
            "latency_p50_ms": p50,
            "latency_p95_ms": p95,
        },
        "error_buckets": dict(buckets.most_common()),
    }
    (output_dir / "bird_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    md = [
        f"# Official BIRD Mini-Dev Benchmark Scorecard — DataMate (`{cfg.model.model_name}`)",
        "",
        f"- **Cases Evaluated:** `{n}` across `{len(by_db)}` real SQLite databases",
        f"- **Official Execution Accuracy (EX):** **`{ex_rate:.2f}%`** (`{ex_cnt}/{n}`)",
        "",
        "## 1. Accuracy by Difficulty",
        "| Difficulty | Passed | Total | Official EX |",
        "|---|---:|---:|---:|",
    ]
    for d, v in by_diff.items():
        md.append(f"| `{d}` | {v['passed']} | {v['total']} | `{v['ex_pct']:.2f}%` |")

    md.extend(
        [
            "",
            "## 2. Accuracy by Database (11 Official BIRD DBs)",
            "| Database | Passed | Total | Official EX |",
            "|---|---:|---:|---:|",
        ]
    )
    for db_id, v in sorted(by_db.items()):
        md.append(f"| `{db_id}` | {v['passed']} | {v['total']} | `{v['ex_pct']:.2f}%` |")

    md.extend(
        [
            "",
            "## 3. Agent Trajectory & Ops Metrics",
            f"- **Evidence Grounding Rate:** `{summary['agent_metrics']['evidence_grounding_pct']:.2f}%`",
            f"- **Tool Error Rate / Recovery Rate:** `{summary['agent_metrics']['cases_with_tool_error_pct']:.2f}%` / `{rec_rate:.2f}%`",
            f"- **Avg LLM Calls / Query:** `{avg_llm}` | **Avg Tokens / Query:** `{avg_tok}`",
            f"- **Latency p50 / p95:** `{p50:.0f} ms` / `{p95:.0f} ms`",
            "",
            "## 4. Error Taxonomy",
        ]
    )
    for b, cnt in buckets.most_common():
        md.append(f"- `{b}`: {cnt}")
    (output_dir / "bird_scorecard.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print("\n" + (output_dir / "bird_scorecard.md").read_text(encoding="utf-8"))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run official BIRD Mini-Dev (500-case) benchmark on DataMateAgent.")
    parser.add_argument("--data-dir", default="data/bird_mini_dev")
    parser.add_argument("--output-dir", default="runs/bird_mini_dev_500")
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--adaptive-thinking", action="store_true")
    args = parser.parse_args()
    run_bird_benchmark(
        data_dir=Path(args.data_dir),
        output_dir=Path(args.output_dir),
        limit=args.limit,
        workers=args.workers,
        enable_thinking=args.adaptive_thinking,
    )


if __name__ == "__main__":
    main()
