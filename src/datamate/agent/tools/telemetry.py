"""Relational Execution Telemetry: general-purpose observation signals attached to SQL tool results.

Zero industry/business hardcoding — inspects the executed SQL AST against the live role-scoped
DuckDB connection to surface silent relational bugs (non-unique JOIN fan-out, cross-table
unbounded date leaks, mixed-status partial-order leaks, and NULL/case-split ranking anomalies)
directly inside the Agent's Observation channel.
"""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field
from typing import Any

import duckdb
import sqlglot
from sqlglot import exp

from datamate.agent.context.builder import discover_dominant_outlier_values

_ISO_DATE_RE = re.compile(r"'(\d{4}-\d{2}-\d{2})'")


@dataclass
class TelemetrySignal:
    severity: str  # "error" | "warning"
    code: str
    message: str


@dataclass
class SQLTelemetryReport:
    has_blocking_anomaly: bool = False
    signals: list[TelemetrySignal] = field(default_factory=list)
    join_checks: list[dict[str, Any]] = field(default_factory=list)
    table_date_bounds: dict[str, dict[str, Any]] = field(default_factory=dict)

    def to_observation_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.signals:
            out["anomalies"] = [
                {"severity": s.severity, "code": s.code, "message": s.message}
                for s in self.signals
            ]
        if self.join_checks:
            out["join_cardinality"] = self.join_checks
        if self.table_date_bounds:
            out["table_date_bounds"] = self.table_date_bounds
        return out


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _extract_table_aliases(select_node: exp.Expression) -> dict[str, str]:
    """Map alias (lowercased) -> base physical table name (lowercased) within a query scope."""
    aliases: dict[str, str] = {}
    for tbl in select_node.find_all(exp.Table):
        tname = (tbl.name or "").lower()
        if not tname:
            continue
        aliases[tname] = tname
        if tbl.alias:
            aliases[tbl.alias.lower()] = tname
    return aliases


def collect_sql_telemetry(
    *,
    sql: str,
    tables_used: list[str],
    columns: list[str],
    rows: list[list[Any]],
    con: duckdb.DuckDBPyConnection,
) -> SQLTelemetryReport:
    """Compute empirical relational telemetry over an executed read-only SQL query."""
    report = SQLTelemetryReport()
    try:
        parsed = sqlglot.parse_one(sql, read="duckdb")
    except Exception:
        return report

    # Load physical schema metadata available inside THIS (role/RLS-scoped) connection
    physical_tables: set[str] = set()
    date_cols_by_table: dict[str, list[str]] = {}
    order_key_by_table: dict[str, str] = {}
    date_max_by_table: dict[str, str] = {}
    try:
        physical_tables = {
            str(r[0]).lower()
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "_dm_table_catalog" in physical_tables:
            for tname, cname, ctype in con.execute(
                "SELECT table_name, column_name, inferred_type FROM _dm_table_catalog"
            ).fetchall():
                if str(ctype or "").lower() in ("date", "timestamp"):
                    date_cols_by_table.setdefault(str(tname).lower(), []).append(str(cname))
        if "_dm_semantic_tables" in physical_tables:
            st_cols = {r[1] for r in con.execute("PRAGMA table_info('_dm_semantic_tables')").fetchall()}
            if "order_key_column" in st_cols:
                for tname, okey, dmax in con.execute(
                    "SELECT table_name, order_key_column, date_coverage_max FROM _dm_semantic_tables"
                ).fetchall():
                    tl = str(tname).lower()
                    if okey:
                        order_key_by_table[tl] = str(okey)
                    if dmax:
                        date_max_by_table[tl] = str(dmax)[:10]
            else:
                for tname, dmax in con.execute(
                    "SELECT table_name, date_coverage_max FROM _dm_semantic_tables"
                ).fetchall():
                    if dmax:
                        date_max_by_table[str(tname).lower()] = str(dmax)[:10]
    except Exception:
        return report

    # Collect CTE names so we don't confuse CTEs with physical tables
    cte_names = {
        (cte.alias or "").lower() for cte in parsed.find_all(exp.CTE) if cte.alias
    }

    # 1. Empirical JOIN Key Uniqueness / Fan-Out Telemetry
    seen_join_checks: set[tuple[str, tuple[str, ...]]] = set()
    for select_node in parsed.find_all(exp.Select):
        aliases = _extract_table_aliases(select_node)
        for join in select_node.args.get("joins") or []:
            rhs = join.this
            if not isinstance(rhs, exp.Table):
                continue
            rhs_table = (rhs.name or "").lower()
            rhs_alias = (rhs.alias or rhs_table).lower()
            if rhs_table in cte_names or rhs_table not in physical_tables:
                continue
            on_expr = join.args.get("on")
            if on_expr is None:
                continue
            rhs_cols: list[str] = []
            for eq in on_expr.find_all(exp.EQ):
                for side in (eq.left, eq.right):
                    if isinstance(side, exp.Column) and side.name:
                        col_tbl = (side.table or "").lower()
                        if col_tbl in (rhs_alias, rhs_table):
                            rhs_cols.append(side.name)
            rhs_cols = sorted(set(rhs_cols))
            if not rhs_cols:
                continue
            sig = (rhs_table, tuple(rhs_cols))
            if sig in seen_join_checks:
                continue
            seen_join_checks.add(sig)
            try:
                cols_sql = ", ".join(_q(c) for c in rhs_cols)
                key_expr = (
                    f"CAST({_q(rhs_cols[0])} AS VARCHAR)"
                    if len(rhs_cols) == 1
                    else " || '|' || ".join(f"COALESCE(CAST({_q(c)} AS VARCHAR), '')" for c in rhs_cols)
                )
                tot_r, dist_r = con.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT ({key_expr})) FROM {_q(rhs_table)} "
                    f"WHERE {_q(rhs_cols[0])} IS NOT NULL"
                ).fetchone()
                tot_i, dist_i = int(tot_r or 0), int(dist_r or 0)
                if dist_i > 0:
                    ratio = round(tot_i / dist_i, 2)
                    report.join_checks.append(
                        {
                            "right_table": rhs_table,
                            "join_keys": rhs_cols,
                            "total_rows": tot_i,
                            "distinct_keys": dist_i,
                            "amplification_ratio": ratio,
                        }
                    )
                    if ratio > 1.05:
                        report.signals.append(
                            TelemetrySignal(
                                severity="error",
                                code="EMPIRICAL_JOIN_FANOUT",
                                message=(
                                    f"JOIN vào bảng '{rhs_table}' theo khóa ({', '.join(rhs_cols)}) bị nhân bản dòng "
                                    f"~{ratio:.2f}x ({tot_i} dòng / {dist_i} khóa duy nhất)! "
                                    f"Hãy thêm cột khóa ghép còn thiếu (VD đơn vị tính/mã lô/ngày) hoặc gom trước trong CTE."
                                ),
                            )
                        )
            except Exception:
                pass

    # 2. Cross-Table Unbounded Date Leak Telemetry (e.g. payment filtered <= T while orders unfiltered!)
    # Inspect each SELECT/CTE scope referencing a single physical table with date columns
    filtered_cutoffs: list[tuple[str, dt.date]] = []
    unfiltered_date_tables: list[tuple[str, str, dt.date]] = []
    for select_node in parsed.find_all(exp.Select):
        direct_tables: list[str] = []
        from_expr = select_node.args.get("from_") or select_node.args.get("from")
        if from_expr is not None:
            for t in from_expr.find_all(exp.Table):
                tn = (t.name or "").lower()
                if tn and tn not in cte_names and tn in physical_tables:
                    direct_tables.append(tn)
        for j in select_node.args.get("joins") or []:
            if isinstance(j.this, exp.Table):
                tn = (j.this.name or "").lower()
                if tn and tn not in cte_names and tn in physical_tables:
                    direct_tables.append(tn)
        if not direct_tables:
            continue
        where_node = select_node.args.get("where")
        where_sql = where_node.sql(dialect="duckdb").lower() if where_node else ""
        lits = []
        for m in _ISO_DATE_RE.finditer(where_sql):
            try:
                lits.append(dt.date.fromisoformat(m.group(1)))
            except ValueError:
                pass
        for tn in set(direct_tables):
            base_tn = tn.removeprefix("_dm_dedup_")
            dcols = date_cols_by_table.get(base_tn) or []
            if not dcols:
                continue
            dmax_str = date_max_by_table.get(base_tn)
            dmax_dt = None
            if dmax_str:
                try:
                    dmax_dt = dt.date.fromisoformat(dmax_str[:10])
                except ValueError:
                    pass
            has_date_col_in_where = any(dc.lower() in where_sql for dc in dcols)
            report.table_date_bounds[base_tn] = {
                "date_columns": dcols,
                "table_max_date": dmax_str,
                "filtered_in_scope": has_date_col_in_where and bool(lits),
            }
            if has_date_col_in_where and lits:
                filtered_cutoffs.append((base_tn, max(lits)))
            elif dmax_dt is not None:
                unfiltered_date_tables.append((base_tn, dcols[0], dmax_dt))

    if filtered_cutoffs and unfiltered_date_tables:
        min_cutoff_tbl, cutoff_dt = min(filtered_cutoffs, key=lambda x: x[1])
        seen_unfiltered: set[str] = set()
        for utbl, udcol, udmax in unfiltered_date_tables:
            if utbl == min_cutoff_tbl or utbl in seen_unfiltered:
                continue
            # Also skip if that same table was filtered in another scope
            if (report.table_date_bounds.get(utbl) or {}).get("filtered_in_scope"):
                continue
            if udmax > cutoff_dt:
                seen_unfiltered.add(utbl)
                report.signals.append(
                    TelemetrySignal(
                        severity="error",
                        code="CROSS_TABLE_UNBOUNDED_DATE",
                        message=(
                            f"Rò rỉ mốc thời gian chéo bảng: bảng '{min_cutoff_tbl}' đang lọc đến {cutoff_dt.isoformat()}, "
                            f"nhưng bảng '{utbl}' (có cột ngày '{udcol}' dữ liệu tới {udmax.isoformat()}) CHƯA lọc ngày <= '{cutoff_dt.isoformat()}'! "
                            f"Các phát sinh tương lai sau {cutoff_dt.isoformat()} đang bị cộng nhầm."
                        ),
                    )
                )

    # 3. Mixed-Status Order Leak Telemetry (filtering line-level status on multi-line order table)
    for select_node in parsed.find_all(exp.Select):
        where_node = select_node.args.get("where")
        if where_node is None:
            continue
        # Detect `status NOT IN (...)` or `COALESCE(status, '') NOT IN (...)`
        excluded_col_vals: list[tuple[str, list[str]]] = []
        for not_node in where_node.find_all(exp.Not):
            inner = not_node.this
            if isinstance(inner, exp.In):
                col_nodes = list(inner.this.find_all(exp.Column))
                vals = [
                    str(e.this)
                    for e in (inner.args.get("expressions") or [])
                    if isinstance(e, exp.Literal) and e.is_string
                ]
                if col_nodes and vals:
                    excluded_col_vals.append((col_nodes[0].name, vals))
        if not excluded_col_vals:
            continue

        # Check if this query already uses an order-level NOT IN subquery on the same order key
        full_sql_low = sql.lower()
        for t in tables_used:
            base_t = t.lower().removeprefix("_dm_dedup_")
            okey = order_key_by_table.get(base_t)
            if not okey or base_t not in physical_tables:
                continue
            if f"{okey.lower()} not in" in full_sql_low or "having" in full_sql_low:
                continue
            for col_name, bad_vals in excluded_col_vals:
                try:
                    t_cols = {
                        str(r[0]).lower()
                        for r in con.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = 'main' AND table_name = ?",
                            [base_t],
                        ).fetchall()
                    }
                    if col_name.lower() not in t_cols or okey.lower() not in t_cols:
                        continue
                    esc_vals = ", ".join("'" + v.replace("'", "''") + "'" for v in bad_vals)
                    mixed_cnt = int(
                        con.execute(
                            f"""
                            SELECT COUNT(*) FROM (
                                SELECT {_q(okey)}
                                FROM {_q(base_t)}
                                WHERE {_q(okey)} IS NOT NULL
                                GROUP BY {_q(okey)}
                                HAVING SUM(CASE WHEN COALESCE(CAST({_q(col_name)} AS VARCHAR), '') IN ({esc_vals}) THEN 1 ELSE 0 END) > 0
                                   AND SUM(CASE WHEN COALESCE(CAST({_q(col_name)} AS VARCHAR), '') NOT IN ({esc_vals}) THEN 1 ELSE 0 END) > 0
                            )
                            """
                        ).fetchone()[0]
                    )
                    if mixed_cnt > 0:
                        report.signals.append(
                            TelemetrySignal(
                                severity="error",
                                code="MIXED_STATUS_ORDER_LEAK",
                                message=(
                                    f"Bảng '{base_t}' có {mixed_cnt} đơn hàng (theo '{okey}') vừa có dòng bị loại ({bad_vals}) "
                                    f"vừa có dòng thường. Lọc từng dòng bằng WHERE sẽ để lọt các dòng còn lại của đơn trả/hủy! "
                                    f"Hãy loại nguyên đơn bằng `{okey} NOT IN (SELECT {okey} FROM {base_t} WHERE ...)`."
                                ),
                            )
                        )
                except Exception:
                    pass

    # 4. Result-Set Quality Telemetry (Statistical dominant-default / NULL top rank & case-variant split)
    has_group_by = parsed.find(exp.Group) is not None
    has_order_by = parsed.find(exp.Order) is not None
    if (has_group_by or has_order_by) and len(rows) >= 1 and columns:
        # Discover statistically dominant sentinel/default values in the queried tables (zero hardcoded wordlists!)
        base_tables_used = {t.lower().removeprefix("_dm_dedup_") for t in tables_used}
        outliers = discover_dominant_outlier_values(con)
        dominant_vals_in_scope: dict[str, tuple[str, str, dict[str, object]]] = {}
        for (otbl, ocol), olist in outliers.items():
            if not base_tables_used or otbl.lower() in base_tables_used:
                for oinfo in olist:
                    dominant_vals_in_scope[str(oinfo["value"]).strip().lower()] = (otbl, ocol, oinfo)

        # Inspect top-5 rows for NULL / empty string / statistically dominant default bucket (even on LIMIT 1!)
        checked_cols = range(min(2, len(columns)))
        flagged_dominant: list[str] = []
        flagged_null = False
        for r in rows[:5]:
            for ci in checked_cols:
                if ci >= len(r):
                    continue
                val = r[ci]
                if val is None or (isinstance(val, str) and not val.strip()):
                    flagged_null = True
                elif isinstance(val, str):
                    low = val.strip().lower()
                    if low in dominant_vals_in_scope:
                        otbl, ocol, oinfo = dominant_vals_in_scope[low]
                        share_pct = int(round(float(oinfo["share"]) * 100))
                        flagged_dominant.append(
                            f"{val!r} ({otbl}.{ocol}: chiếm {share_pct}% số dòng, gấp {oinfo['lift']}x kỳ vọng phân bố đều)"
                        )
        if flagged_dominant:
            report.signals.append(
                TelemetrySignal(
                    severity="error",
                    code="DOMINANT_DEFAULT_ENTITY_IN_TOP_RANK",
                    message=(
                        f"Kết quả xếp hạng trả về giá trị mặc định/outlier thống kê ở vị trí top đầu: {', '.join(flagged_dominant[:2])}. "
                        f"Đây thường là nhóm mặc định/vãng lai/chưa định danh; nếu câu hỏi xếp hạng đối tượng cụ thể, hãy kiểm tra và loại bỏ trước khi xếp hạng."
                    ),
                )
            )
        elif flagged_null and len(rows) >= 2:
            report.signals.append(
                TelemetrySignal(
                    severity="warning",
                    code="ANONYMOUS_OR_NULL_IN_TOP_RANK",
                    message=(
                        "Kết quả xếp hạng có chứa giá trị NULL/rỗng ở top đầu. "
                        "Nếu câu hỏi xếp hạng đối tượng định danh, hãy lọc bỏ giá trị NULL/rỗng."
                    ),
                )
            )
        # Check case-variant duplicate strings in any text column of output
        if len(rows) >= 2:
            for ci in range(min(2, len(columns))):
                str_vals = [str(r[ci]).strip() for r in rows if ci < len(r) and isinstance(r[ci], str) and r[ci].strip()]
                folded_map: dict[str, set[str]] = {}
                for sv in str_vals:
                    folded_map.setdefault(sv.lower(), set()).add(sv)
                dups = [sorted(vs) for vs in folded_map.values() if len(vs) > 1]
                if dups:
                    report.signals.append(
                        TelemetrySignal(
                            severity="warning",
                            code="CASE_VARIANT_GROUP_SPLIT",
                            message=(
                                f"Cột '{columns[ci]}' trong kết quả bị tách nhóm do khác hoa/thường: {dups[:3]}. "
                                f"Hãy GROUP BY theo mã định danh (ma_*) hoặc LOWER(TRIM(...)) để không tách đôi cùng một đối tượng."
                            ),
                        )
                    )

    report.has_blocking_anomaly = any(s.severity == "error" for s in report.signals)
    return report
