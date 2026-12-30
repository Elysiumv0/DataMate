"""SQL AST Validator and Fan-Out Risk Guard using sqlglot (DuckDB dialect)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import sqlglot
from sqlglot import exp

_ALLOWED_ROOT_EXPRS = (exp.Select, exp.Union, exp.Intersect, exp.Except, exp.Subquery)

_FORBIDDEN_FUNCTIONS = {
    "read_csv",
    "read_csv_auto",
    "read_parquet",
    "parquet_scan",
    "read_json",
    "read_json_auto",
    "read_text",
    "read_blob",
    "glob",
    "sqlite_scan",
    "sqlite_attach",
    "postgres_scan",
    "mysql_scan",
    "http_get",
    "load",
    "install",
}

_FORBIDDEN_KEYWORDS_RE = re.compile(
    r"\b(ATTACH|DETACH|COPY|EXPORT|IMPORT|PRAGMA|INSTALL|LOAD|CREATE|DROP|ALTER|INSERT|UPDATE|DELETE|TRUNCATE|MERGE|CALL)\b",
    re.IGNORECASE,
)


@dataclass
class SQLValidationResult:
    valid: bool
    normalized_sql: str | None = None
    tables_used: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def validate_readonly_duckdb_sql(
    sql: str,
    *,
    allowed_tables: set[str] | None = None,
    fanout_pairs: set[tuple[str, str]] | None = None,
) -> SQLValidationResult:
    """Parse and validate DuckDB SQL AST: enforce read-only, block external access, warn on fan-out joins."""
    if not sql or not sql.strip():
        return SQLValidationResult(valid=False, errors=["Empty SQL query."])

    # Fast lexical pre-check for dangerous statements
    m_forb = _FORBIDDEN_KEYWORDS_RE.search(sql)
    if m_forb:
        return SQLValidationResult(
            valid=False,
            errors=[f"Forbidden SQL keyword '{m_forb.group(1).upper()}': only read-only SELECT queries are permitted."],
        )

    try:
        parsed_list = sqlglot.parse(sql, read="duckdb")
    except Exception as exc:
        return SQLValidationResult(valid=False, errors=[f"SQL syntax error: {exc}"])

    parsed_list = [p for p in parsed_list if p is not None]
    if len(parsed_list) != 1:
        return SQLValidationResult(
            valid=False,
            errors=[f"Expected exactly 1 SQL statement, got {len(parsed_list)}."],
        )

    root = parsed_list[0]
    if not isinstance(root, _ALLOWED_ROOT_EXPRS):
        return SQLValidationResult(
            valid=False,
            errors=[f"Root expression '{type(root).__name__}' is not allowed; only SELECT/WITH/UNION queries permitted."],
        )

    errors: list[str] = []
    warnings: list[str] = []

    # Check forbidden table/file/network functions (handle both Anonymous and typed sqlglot Func nodes like ReadCSV)
    for fn in root.find_all(exp.Anonymous, exp.Func):
        candidates = {
            (fn.name or "").lower(),
            (fn.sql_name() or "").lower(),
            type(fn).__name__.lower(),
        }
        hit = candidates & _FORBIDDEN_FUNCTIONS
        if hit:
            errors.append(f"Forbidden external-access function '{sorted(hit)[0]}()' blocked by security policy.")

    # Collect CTE names so we don't flag CTEs as unknown physical tables
    cte_names = {cte.alias_or_name.lower() for cte in root.find_all(exp.CTE) if cte.alias_or_name}
    tables_used: list[str] = []
    for tbl in root.find_all(exp.Table):
        tname = tbl.name
        if not tname:
            continue
        low = tname.lower()
        if low in cte_names:
            continue
        if low not in tables_used:
            tables_used.append(low)

    if allowed_tables is not None:
        allowed_low = {t.lower() for t in allowed_tables}
        for t in tables_used:
            if t not in allowed_low:
                errors.append(
                    f"Unknown or unauthorized table '{t}'. Available tables: {sorted(allowed_low)[:12]}"
                )

    # Block physical-table CROSS JOIN Cartesian explosions (allow CTE/subquery scalar CROSS JOINs for % totals)
    for select_node in root.find_all(exp.Select):
        from_clause = select_node.args.get("from_")
        from_tbl = from_clause.this if from_clause is not None else None
        from_is_physical = isinstance(from_tbl, exp.Table) and (from_tbl.name or "").lower() not in cte_names
        for join_node in select_node.args.get("joins") or []:
            join_kind = (join_node.args.get("kind") or "").upper()
            join_side = (join_node.args.get("side") or "").upper()
            join_this = join_node.this
            join_is_physical = isinstance(join_this, exp.Table) and (join_this.name or "").lower() not in cte_names
            has_join_cond = bool(join_node.args.get("on") or join_node.args.get("using"))
            if from_is_physical and join_is_physical and (
                join_kind == "CROSS" or (not has_join_cond and join_kind != "NATURAL" and not join_side)
            ):
                errors.append(
                    f"Resource guardrail: unconstrained CROSS/Cartesian JOIN between physical tables "
                    f"'{from_tbl.name}' and '{join_this.name}' is blocked. Specify an explicit ON/USING join key "
                    f"or aggregate to a scalar CTE first."
                )

    # Fan-out join warning check against Gold Semantic Relationships
    if fanout_pairs and len(tables_used) >= 2:
        has_sum = any(isinstance(n, exp.Sum) for n in root.find_all(exp.Sum))
        if has_sum:
            for i in range(len(tables_used)):
                for j in range(i + 1, len(tables_used)):
                    t1, t2 = tables_used[i], tables_used[j]
                    if (t1, t2) in fanout_pairs or (t2, t1) in fanout_pairs:
                        warnings.append(
                            f"Fan-out risk: query sums values while joining '{t1}' and '{t2}' (many_to_many/one_to_many). "
                            f"Verify aggregation happens in a CTE before joining to avoid overcounting."
                        )

    if errors:
        return SQLValidationResult(valid=False, tables_used=tables_used, errors=errors, warnings=warnings)

    return SQLValidationResult(
        valid=True,
        normalized_sql=root.sql(dialect="duckdb"),
        tables_used=tables_used,
        warnings=warnings,
    )
