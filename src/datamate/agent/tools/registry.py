"""Controlled 5-Tool Belt with Pydantic argument validation, OpenAI tool schemas, and trace logging."""

from __future__ import annotations

from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, Field, ValidationError

from datamate.agent.tools.sandbox import (
    create_ephemeral_rls_connection,
    execute_duckdb_readonly,
    execute_python_sandbox,
    readonly_duckdb_config,
)
from datamate.agent.tools.telemetry import collect_sql_telemetry
from datamate.agent.guardrails.sql_ast import validate_readonly_duckdb_sql
from datamate.agent.tools.time_resolver import SolarLunarCalendar, resolve_time_window
from datamate.core.contracts.security import Principal
from datamate.core.text import fold_vietnamese
from datamate.infra.observability.tracing import TraceRecorder


class InspectSchemaArgs(BaseModel):
    tables: list[str] | None = Field(default=None, description="Optional list of table names to inspect.")


class ResolveEntityArgs(BaseModel):
    query: str = Field(min_length=1, description="Entity text (accented or accentless Vietnamese, or code).")
    table: str | None = None
    column: str | None = None
    limit: int = Field(default=10, ge=1, le=25)


class ResolveTimeArgs(BaseModel):
    intent: str = Field(
        description="today | yesterday | this_week | last_week | this_month_mtd | last_month | month | quarter | ytd | last_n_days | tet | custom_range"
    )
    year: int | None = None
    month: int | None = None
    quarter: int | None = None
    n_days: int | None = None
    start_date: str | None = None
    end_date: str | None = None


class RunSQLArgs(BaseModel):
    sql: str = Field(min_length=5, description="Read-only DuckDB SELECT query.")
    fast_answer_type: str | None = Field(
        default=None,
        description=(
            "Optional 1-call scalar fast-path: set ONLY when this SQL returns a single 1x1 cell that directly answers "
            "the question ('number' | 'percent' | 'string' | 'date' | 'boolean'). Omit for multi-column/list/table queries."
        ),
    )
    fast_answer_unit: str | None = Field(
        default=None,
        description="Optional unit for fast_answer_type (e.g. 'VND', '%').",
    )


class RunPythonArgs(BaseModel):
    code: str = Field(
        min_length=5,
        description=(
            "Analytical Python code with preloaded `pd` (pandas), `np` (numpy), read-only DuckDB `con`, "
            "`query_df(sql)`, stateful `save_df(name, df)` / `load_df(name)` / `STATE` across steps, "
            "assigning final output to `RESULT` and optional chart specs to `CHARTS`."
        ),
    )


TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "inspect_schema",
            "description": "Inspect Gold DuckDB tables, columns, roles, PKs, relationships, and negative guardrails.",
            "parameters": InspectSchemaArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "resolve_entity",
            "description": "Search the accent-folded entity index to find exact Vietnamese product/customer/category/status values in the database.",
            "parameters": ResolveEntityArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "resolve_time_window",
            "description": "Deterministically compute exact [start_date, end_date] and comparison period for Vietnamese solar/lunar time expressions.",
            "parameters": ResolveTimeArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_duckdb_sql",
            "description": "Validate SQL AST (read-only + fan-out guard) and execute against the tenant's Gold DuckDB snapshot.",
            "parameters": RunSQLArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_python_sandbox",
            "description": (
                "Run isolated stateful Python data science code (`pd`, `np`, `query_df(sql)`, `save_df`/`load_df`, `STATE`) "
                "for root-cause decomposition, anomaly detection, churn/cohort, velocity/stockout, what-if simulations, "
                "and multi-step calculations. Assign output to `RESULT` and optional chart dicts to `CHARTS`."
            ),
            "parameters": RunPythonArgs.model_json_schema(),
        },
    },
]


class WorkspaceToolBelt:
    """Tenant- & principal-scoped, read-only tool executor bound strictly to one role Gold DuckDB."""

    def __init__(
        self,
        *,
        gold_duckdb_path: Path,
        as_of_date: str,
        calendar: SolarLunarCalendar | None = None,
        principal: Principal | None = None,
        row_filters: dict[str, list[str]] | None = None,
        sandbox_state_dir: Path | None = None,
    ) -> None:
        self.gold_duckdb_path = gold_duckdb_path
        self.as_of_date = as_of_date
        self.calendar = calendar or SolarLunarCalendar()
        self.principal = principal
        self.row_filters = dict(row_filters if row_filters is not None else (principal.row_filters if principal else {}))
        self.sandbox_state_dir = sandbox_state_dir
        self._allowed_tables, self._fanout_pairs = self._load_security_metadata()

    def allowed_tool_schemas(self) -> list[dict[str, Any]]:
        """Return OpenAI tool schemas filtered by principal permissions."""
        if self.principal is not None and not self.principal.allow_python_sandbox:
            return [s for s in TOOL_SCHEMAS if s["function"]["name"] != "run_python_sandbox"]
        return list(TOOL_SCHEMAS)

    def _open_read_con(self) -> duckdb.DuckDBPyConnection:
        if self.row_filters:
            return create_ephemeral_rls_connection(self.gold_duckdb_path, row_filters=self.row_filters)
        return duckdb.connect(
            str(self.gold_duckdb_path),
            read_only=True,
            config=readonly_duckdb_config(),
        )

    def _load_security_metadata(self) -> tuple[set[str], set[tuple[str, str]]]:
        con = self._open_read_con()
        try:
            tables = {
                r[0].lower()
                for r in con.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
                ).fetchall()
            }
            fanout: set[tuple[str, str]] = set()
            if "_dm_semantic_relationships" in tables:
                for ft, tt, fr in con.execute(
                    "SELECT from_table, to_table, fanout_risk FROM _dm_semantic_relationships"
                ).fetchall():
                    if fr:
                        fanout.add((str(ft).lower(), str(tt).lower()))
            return tables, fanout
        finally:
            con.close()

    def dispatch(
        self,
        tool_name: str,
        raw_args: dict[str, Any],
        tracer: TraceRecorder | None = None,
    ) -> dict[str, Any]:
        """Validate arguments and dispatch to the requested tool with span tracing."""
        kind = "sandbox" if tool_name in ("run_duckdb_sql", "run_python_sandbox") else "tool"
        if tracer is not None:
            with tracer.span(f"tool:{tool_name}", kind=kind) as sp:
                res = self._execute(tool_name, raw_args)
                if not res.get("ok"):
                    sp.set_error(res.get("error_code", "ToolError"))
                return res
        return self._execute(tool_name, raw_args)

    def _execute(self, tool_name: str, raw_args: dict[str, Any]) -> dict[str, Any]:
        try:
            if tool_name == "inspect_schema":
                args = InspectSchemaArgs.model_validate(raw_args)
                return self._inspect_schema(args)
            if tool_name == "resolve_entity":
                args = ResolveEntityArgs.model_validate(raw_args)
                return self._resolve_entity(args)
            if tool_name == "resolve_time_window":
                args = ResolveTimeArgs.model_validate(raw_args)
                win = resolve_time_window(
                    intent=args.intent,
                    as_of_date=self.as_of_date,
                    year=args.year,
                    month=args.month,
                    quarter=args.quarter,
                    n_days=args.n_days,
                    start_date=args.start_date,
                    end_date=args.end_date,
                    calendar=self.calendar,
                )
                return {"ok": True, "window": win.model_dump()}
            if tool_name == "run_duckdb_sql":
                args = RunSQLArgs.model_validate(raw_args)
                return self._run_sql(args)
            if tool_name == "run_python_sandbox":
                if self.principal is not None and not self.principal.allow_python_sandbox:
                    return {
                        "ok": False,
                        "error_code": "PermissionDenied",
                        "error": f"Role '{self.principal.role_id}' is not permitted to use run_python_sandbox.",
                    }
                args = RunPythonArgs.model_validate(raw_args)
                return self._run_python(args)
            return {"ok": False, "error_code": "UnknownTool", "error": f"Unknown tool: {tool_name!r}"}
        except ValidationError as exc:
            return {"ok": False, "error_code": "ArgumentValidationError", "error": str(exc)[:600]}
        except Exception as exc:
            return {"ok": False, "error_code": type(exc).__name__, "error": str(exc)[:600]}

    def _inspect_schema(self, args: InspectSchemaArgs) -> dict[str, Any]:
        con = self._open_read_con()
        try:
            if args.tables:
                tlist = [t.lower() for t in args.tables]
                placeholders = ", ".join("?" for _ in tlist)
                cols = con.execute(
                    f"SELECT table_name, column_name, original_column_name, inferred_type, distinct_count, min_value, max_value "
                    f"FROM _dm_table_catalog WHERE LOWER(table_name) IN ({placeholders})",
                    tlist,
                ).fetchall()
            else:
                cols = con.execute(
                    "SELECT table_name, column_name, original_column_name, inferred_type, distinct_count, min_value, max_value "
                    "FROM _dm_table_catalog"
                ).fetchall()
            rels = con.execute(
                "SELECT from_table, from_column, to_table, to_column, cardinality, fanout_risk, join_warning "
                "FROM _dm_semantic_relationships"
            ).fetchall() if "_dm_semantic_relationships" in self._allowed_tables else []
            guards = con.execute(
                "SELECT code, domain, reason FROM _dm_negative_guardrails"
            ).fetchall() if "_dm_negative_guardrails" in self._allowed_tables else []
            return {
                "ok": True,
                "columns": [
                    {
                        "table": r[0],
                        "column": r[1],
                        "original": r[2],
                        "type": r[3],
                        "distinct": r[4],
                        "min": r[5],
                        "max": r[6],
                    }
                    for r in cols
                ],
                "relationships": [
                    {
                        "from": f"{r[0]}.{r[1]}",
                        "to": f"{r[2]}.{r[3]}",
                        "cardinality": r[4],
                        "fanout_risk": r[5],
                        "warning": r[6],
                    }
                    for r in rels
                ],
                "negative_guardrails": [{"code": r[0], "domain": r[1], "reason": r[2]} for r in guards],
            }
        finally:
            con.close()

    @staticmethod
    def _trigrams(s: str) -> set[str]:
        padded = f"  {s}  "
        return {padded[i : i + 3] for i in range(max(0, len(padded) - 2))}

    @classmethod
    def _fuzzy_score(cls, query_folded: str, cand_folded: str) -> float:
        """General-purpose char-trigram + token-overlap + SequenceMatcher similarity (zero language regexes)."""
        if query_folded == cand_folded:
            return 1.0
        if query_folded in cand_folded:
            return 0.90 + 0.08 * (len(query_folded) / max(1, len(cand_folded)))
        q_toks = set(query_folded.split())
        c_toks = set(cand_folded.split())
        tok_recall = len(q_toks & c_toks) / max(1, len(q_toks))
        q_tri = cls._trigrams(query_folded)
        c_tri = cls._trigrams(cand_folded)
        tri_sim = len(q_tri & c_tri) / max(1, len(q_tri | c_tri))
        seq_sim = SequenceMatcher(None, query_folded, cand_folded).ratio()
        return max(0.50 * tok_recall + 0.30 * tri_sim + 0.20 * seq_sim, 0.60 * seq_sim + 0.40 * tri_sim)

    def _resolve_entity(self, args: ResolveEntityArgs) -> dict[str, Any]:
        folded = fold_vietnamese(args.query)
        if not folded:
            return {"ok": True, "matches": []}

        con = self._open_read_con()
        try:
            where_parts = ["1=1"]
            params: list[Any] = []
            if args.table:
                where_parts.append("LOWER(table_name) = ?")
                params.append(args.table.lower())
            if args.column:
                where_parts.append("LOWER(column_name) = ?")
                params.append(args.column.lower())

            # Fast exact/substring hit first
            like_params = list(params) + [f"%{folded}%", args.limit]
            rows = con.execute(
                f"SELECT table_name, column_name, raw_value, folded_value, row_freq "
                f"FROM _dm_entity_index WHERE {' AND '.join(where_parts)} AND folded_value LIKE ? "
                f"ORDER BY (folded_value = '{folded.replace(chr(39), '')}') DESC, row_freq DESC LIMIT ?",
                like_params,
            ).fetchall()

            # General-purpose trigram + token-overlap + fuzzy ranking (handles typos, reordering, abbreviations)
            if not rows:
                cands = con.execute(
                    f"SELECT table_name, column_name, raw_value, folded_value, row_freq "
                    f"FROM _dm_entity_index WHERE {' AND '.join(where_parts)} ORDER BY row_freq DESC LIMIT 4000",
                    params,
                ).fetchall()
                scored: list[tuple[float, tuple]] = []
                for c in cands:
                    sc = self._fuzzy_score(folded, str(c[3]))
                    if sc >= 0.48:
                        scored.append((sc, c))
                scored.sort(key=lambda x: (-x[0], -int(x[1][4])))
                rows = [c for _, c in scored[: args.limit]]

            return {
                "ok": True,
                "query_folded": folded,
                "matches": [
                    {
                        "table": r[0],
                        "column": r[1],
                        "raw_value": r[2],
                        "row_freq": r[4],
                    }
                    for r in rows
                ],
            }
        finally:
            con.close()

    def _run_sql(self, args: RunSQLArgs) -> dict[str, Any]:
        check = validate_readonly_duckdb_sql(
            args.sql,
            allowed_tables=self._allowed_tables,
            fanout_pairs=self._fanout_pairs,
        )
        if not check.valid:
            return {
                "ok": False,
                "error_code": "SQLGuardRejected",
                "error": "; ".join(check.errors),
            }
        norm_sql = check.normalized_sql or args.sql
        res = execute_duckdb_readonly(
            self.gold_duckdb_path,
            norm_sql,
            row_filters=(self.row_filters or None),
        )
        if not res.ok:
            return {"ok": False, "error_code": "DuckDBExecutionError", "error": res.error}
        telemetry_dict: dict[str, Any] = {}
        has_blocking_telemetry = False
        try:
            t_con = self._open_read_con()
            try:
                t_rep = collect_sql_telemetry(
                    sql=norm_sql,
                    tables_used=check.tables_used,
                    columns=res.columns,
                    rows=res.rows,
                    con=t_con,
                )
                telemetry_dict = t_rep.to_observation_dict()
                has_blocking_telemetry = t_rep.has_blocking_anomaly
            finally:
                t_con.close()
        except Exception:
            pass
        payload: dict[str, Any] = {
            "ok": True,
            "tables_used": check.tables_used,
            "warnings": check.warnings,
            "columns": res.columns,
            "rows": res.rows,
            "total_rows": res.total_rows,
            "truncated": res.truncated,
        }
        if telemetry_dict:
            payload["relational_telemetry"] = telemetry_dict
            payload["has_blocking_telemetry"] = has_blocking_telemetry
        return payload

    def _run_python(self, args: RunPythonArgs) -> dict[str, Any]:
        res = execute_python_sandbox(
            self.gold_duckdb_path,
            args.code,
            as_of_date=self.as_of_date,
            row_filters=(self.row_filters or None),
            state_dir=self.sandbox_state_dir,
        )
        if not res.ok:
            return {
                "ok": False,
                "error_code": "PythonSandboxError",
                "error": res.error,
                "stdout": res.stdout,
            }
        out: dict[str, Any] = {
            "ok": True,
            "stdout": res.stdout,
            "result_value": res.result_value,
        }
        if res.charts:
            out["charts"] = res.charts
        if res.saved_vars:
            out["saved_vars"] = res.saved_vars
        return out
