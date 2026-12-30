"""2.8 Schema-Driven Semantic SQL Critic: pure AST + Gold DuckDB metadata audit (zero question regexes)."""

from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from datamate.agent.tools.sandbox import readonly_duckdb_config
import sqlglot
from sqlglot import exp

_DATE_FILTER_SQL_RE = re.compile(r"\d{4}-\d{2}-\d{2}|between|<=|<|date_trunc|extract", re.IGNORECASE)
_ISO_LITERAL_RE = re.compile(r"'(\d{4}-\d{2}-\d{2})'")
_DATE_ONLY_STR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ORDER_KEY_PREFIXES = ("ma_don", "ma_hd", "ma_hoa_don", "so_hd", "so_don", "ma_gd", "order_id")
_ORDER_KEY_EXACT = {"ma_phieu", "so_phieu"}
_CANCEL_RETURN_ENUM_MARKERS = ("hủy", "huỷ", "huy", "trả", "hoàn", "cancel", "return", "void")


@dataclass
class CriticIssue:
    severity: str  # "error" | "warning"
    code: str
    message: str


@dataclass
class SQLCriticReport:
    passed: bool
    issues: list[CriticIssue] = field(default_factory=list)

    def to_repair_feedback(self) -> str:
        lines = ["Semantic SQL Critic phát hiện vấn đề dữ liệu cần sửa trước khi trả lời:"]
        for iss in self.issues:
            lines.append(f"- [{iss.code}] {iss.message}")
        return "\n".join(lines)


def audit_sql_semantics(
    *,
    sql: str,
    tables_used: list[str],
    gold_duckdb_path: Path,
    as_of_date: str,
) -> SQLCriticReport:
    """Audit executed DuckDB SQL strictly against Gold schema metadata (industry-agnostic, zero question regex)."""
    issues: list[CriticIssue] = []

    try:
        parsed = sqlglot.parse_one(sql, read="duckdb")
    except Exception:
        return SQLCriticReport(passed=True)

    has_agg = any(isinstance(n, (exp.Sum, exp.Count, exp.Avg)) for n in parsed.find_all(exp.AggFunc))
    has_where = parsed.find(exp.Where) is not None
    where_sql = " ".join(w.sql(dialect="duckdb").lower() for w in parsed.find_all(exp.Where))

    con = duckdb.connect(str(gold_duckdb_path), read_only=True, config=readonly_duckdb_config())
    try:
        st_cols = {r[1] for r in con.execute("PRAGMA table_info('_dm_semantic_tables')").fetchall()}
        has_scope_cols = {"order_level_columns", "order_key_column"}.issubset(st_cols)
        if has_scope_cols:
            sem_tables = {
                r[0].lower(): {
                    "dups": int(r[1] or 0),
                    "dup_policy": str(r[2] or "keep_all"),
                    "date_max": r[3],
                    "row_count": int(r[4] or 0),
                    "order_key": r[5],
                    "per_order_cols": {str(c).lower() for c in (json.loads(r[6]) if r[6] else [])},
                }
                for r in con.execute(
                    "SELECT table_name, exact_duplicate_rows, duplicate_policy, date_coverage_max, "
                    "row_count, order_key_column, order_level_columns "
                    "FROM _dm_semantic_tables"
                ).fetchall()
            }
        else:
            sem_tables = {
                r[0].lower(): {
                    "dups": int(r[1] or 0),
                    "dup_policy": str(r[2] or "keep_all"),
                    "date_max": r[3],
                    "row_count": int(r[4] or 0),
                    "order_key": None,
                    "per_order_cols": set(),
                }
                for r in con.execute(
                    "SELECT table_name, exact_duplicate_rows, duplicate_policy, date_coverage_max, row_count "
                    "FROM _dm_semantic_tables"
                ).fetchall()
            }
        grain_keys: dict[str, tuple[str, float]] = {}
        timestamp_cols: dict[str, set[str]] = {}
        for tname_r, cname_r, dcnt_r, ctype_r in con.execute(
            "SELECT table_name, column_name, distinct_count, inferred_type FROM _dm_table_catalog"
        ).fetchall():
            tl = str(tname_r).lower()
            cl = str(cname_r).lower()
            if str(ctype_r or "").lower() == "timestamp":
                timestamp_cols.setdefault(tl, set()).add(cl)
            rcnt = (sem_tables.get(tl) or {}).get("row_count", 0)
            dcnt = int(dcnt_r or 0)
            if tl not in grain_keys and rcnt >= 20 and dcnt >= 5:
                ratio = rcnt / dcnt
                if 1.15 <= ratio <= 25.0 and (cl.startswith(_ORDER_KEY_PREFIXES) or cl in _ORDER_KEY_EXACT):
                    grain_keys[tl] = (str(cname_r), ratio)
        fanout_pairs = {
            (str(r[0]).lower(), str(r[1]).lower())
            for r in con.execute(
                "SELECT from_table, to_table FROM _dm_semantic_relationships WHERE fanout_risk = TRUE"
            ).fetchall()
        }
        # Discover status columns empirically from low-cardinality _dm_entity_index values
        status_cols_by_table: dict[str, tuple[str, list[str]]] = {}
        for tname_r, cname_r, raw_v in con.execute(
            """
            SELECT e.table_name, e.column_name, e.raw_value
            FROM _dm_entity_index e
            JOIN _dm_table_catalog c
              ON e.table_name = c.table_name AND e.column_name = c.column_name
            WHERE c.distinct_count BETWEEN 2 AND 15
            """
        ).fetchall():
            tl = str(tname_r).lower()
            v_str = str(raw_v or "")
            v_low = v_str.lower()
            if any(m in v_low for m in _CANCEL_RETURN_ENUM_MARKERS):
                prev = status_cols_by_table.get(tl)
                if prev is None:
                    status_cols_by_table[tl] = (str(cname_r), [v_str])
                elif prev[0] == str(cname_r) and v_str not in prev[1] and len(prev[1]) < 6:
                    prev[1].append(v_str)
    finally:
        con.close()

    # 1. Dedup View Invariant: if table has export-error duplicates, aggregating raw table without _dm_dedup_* is an error
    if has_agg:
        for t in tables_used:
            t_low = t.lower()
            meta = sem_tables.get(t_low)
            if meta and meta["dup_policy"] == "dedup_within_order" and meta["dups"] > 0:
                if not t_low.startswith("_dm_dedup_"):
                    issues.append(
                        CriticIssue(
                            severity="error",
                            code="MISSING_DEDUP_VIEW",
                            message=(
                                f"Bảng '{t}' có {meta['dups']} dòng trùng xuất lỗi trong cùng đơn. "
                                f"Hãy query từ view '_dm_dedup_{t}' thay vì '{t}' để tránh cộng trùng."
                            ),
                        )
                    )

    # 2. Temporal as_of_date Cutoff Invariant: if table has rows strictly AFTER as_of_date, SQL must filter dates
    try:
        as_of_dt = dt.date.fromisoformat(as_of_date[:10])
        has_future_rows = False
        for t in tables_used:
            base_t = t.lower().removeprefix("_dm_dedup_")
            dmax = (sem_tables.get(base_t) or {}).get("date_max")
            if dmax:
                try:
                    if dt.date.fromisoformat(str(dmax)[:10]) > as_of_dt:
                        has_future_rows = True
                        break
                except ValueError:
                    pass
        if has_future_rows and has_agg:
            if not has_where or not _DATE_FILTER_SQL_RE.search(where_sql):
                issues.append(
                    CriticIssue(
                        severity="error",
                        code="MISSING_AS_OF_DATE_FILTER",
                        message=(
                            f"Bảng chứa dữ liệu sau ngày as_of_date ({as_of_date}), "
                            f"nhưng câu SQL tổng hợp chưa lọc ngày <= '{as_of_date}'."
                        ),
                    )
                )
            else:
                # Detect future upper-bound literals like <= DATE '2026-09-30' when as_of_date = '2026-09-10'
                future_lits: list[str] = []
                for m_lit in _ISO_LITERAL_RE.finditer(where_sql):
                    try:
                        lit_dt = dt.date.fromisoformat(m_lit.group(1))
                        if lit_dt > as_of_dt + dt.timedelta(days=1):
                            future_lits.append(m_lit.group(1))
                    except ValueError:
                        pass
                if future_lits:
                    issues.append(
                        CriticIssue(
                            severity="error",
                            code="FUTURE_DATE_UPPER_BOUND",
                            message=(
                                f"Câu SQL lọc ngày tới {max(future_lits)} vượt quá as_of_date ({as_of_date}) "
                                f"trong khi bảng có dữ liệu tương lai. Hãy chặn trên bằng <= DATE '{as_of_date}'."
                            ),
                        )
                    )
    except ValueError:
        pass

    # 3. Line-item Grain COUNT(*) Alert (non-blocking warning, pure schema cardinality)
    counts = list(parsed.find_all(exp.Count))
    has_count_star = any(isinstance(c.this, exp.Star) for c in counts)
    has_count_distinct = any(isinstance(c.this, exp.Distinct) for c in counts)
    if has_count_star and not has_count_distinct:
        for t in tables_used:
            base_t = t.lower().removeprefix("_dm_dedup_")
            gk = grain_keys.get(base_t)
            if gk:
                key_col, ratio = gk
                issues.append(
                    CriticIssue(
                        severity="warning",
                        code="LINE_ITEM_COUNT_STAR_ALERT",
                        message=(
                            f"Bảng '{t}' có trung bình ~{ratio:.1f} dòng/{key_col} (mỗi đơn nhiều dòng). "
                            f"Nếu câu hỏi đếm SỐ ĐƠN hoặc tính % ĐƠN, hãy dùng COUNT(DISTINCT {key_col}) thay vì COUNT(*)."
                        ),
                    )
                )
                break

    # 4. Unfiltered Cancel/Return Status Column Alert (non-blocking warning, pure Gold enum + AST)
    if has_agg:
        referenced_cols = {c.name.lower() for c in parsed.find_all(exp.Column) if c.name}
        for t in tables_used:
            base_t = t.lower().removeprefix("_dm_dedup_")
            st_info = status_cols_by_table.get(base_t)
            if st_info:
                st_col, bad_vals = st_info
                if st_col.lower() not in referenced_cols:
                    vals_str = ", ".join(repr(v) for v in bad_vals)
                    issues.append(
                        CriticIssue(
                            severity="warning",
                            code="UNFILTERED_STATUS_ALERT",
                            message=(
                                f"Bảng '{t}' có cột trạng thái '{st_col}' chứa giá trị hủy/trả ({vals_str}), "
                                f"nhưng câu SQL chưa lọc cột này. Nếu tính doanh thu / đơn hợp lệ / số lượng bán, "
                                f"hãy lọc loại đơn hủy/trả bằng COALESCE(\"{st_col}\", '') NOT IN (...)."
                            ),
                        )
                    )
                    break

    # 5. Direct SUM() on empirically repeated PER_ORDER column without CTE/subquery deduplication
    has_cte = parsed.find(exp.CTE) is not None
    has_subquery = parsed.find(exp.Subquery) is not None
    if not has_cte and not has_subquery:
        active_per_order: dict[str, tuple[str, str]] = {}
        for t in tables_used:
            base_t = t.lower().removeprefix("_dm_dedup_")
            meta = sem_tables.get(base_t) or {}
            okey = meta.get("order_key") or "order_id"
            for col_l in meta.get("per_order_cols") or set():
                active_per_order[col_l] = (t, str(okey))
        if active_per_order:
            flagged_cols: set[str] = set()
            for sum_node in parsed.find_all(exp.Sum):
                for col_node in sum_node.find_all(exp.Column):
                    cname_l = (col_node.name or "").lower()
                    if cname_l in active_per_order and cname_l not in flagged_cols:
                        flagged_cols.add(cname_l)
                        tbl_name, okey = active_per_order[cname_l]
                        issues.append(
                            CriticIssue(
                                severity="error",
                                code="SUM_OF_PER_ORDER_COLUMN",
                                message=(
                                    f"Cột '{col_node.name}' trong bảng '{tbl_name}' mang giá trị cấp ĐƠN HÀNG lặp lại trên từng dòng (PER_ORDER). "
                                    f"SUM trực tiếp sẽ cộng trùng nhiều lần! Hãy dedup theo '{okey}' trong CTE trước khi SUM hoặc dùng cột PER_LINE."
                                ),
                            )
                        )

    # 6. Silent TIMESTAMP <= 'YYYY-MM-DD' boundary truncation (drops non-midnight rows of the last day)
    active_ts_cols: set[str] = set()
    for t in tables_used:
        base_t = t.lower().removeprefix("_dm_dedup_")
        active_ts_cols.update(timestamp_cols.get(base_t, set()))
    if active_ts_cols:
        def _extract_date_only_literal(node: exp.Expression | None) -> str | None:
            if node is None:
                return None
            if isinstance(node, exp.Literal) and node.is_string:
                s = str(node.this).strip()
                return s if _DATE_ONLY_STR_RE.match(s) else None
            if isinstance(node, exp.Cast) and isinstance(node.this, exp.Literal) and node.this.is_string:
                s = str(node.this.this).strip()
                to_sql = (node.to.sql(dialect="duckdb") if node.to else "").upper()
                if to_sql == "DATE" and _DATE_ONLY_STR_RE.match(s):
                    return s
            # Handle sqlglot `DATE 'YYYY-MM-DD'` parsed as exp.Date / exp.DateStrToDate
            if isinstance(node, (exp.Date, exp.DateStrToDate)) and isinstance(node.this, exp.Literal) and node.this.is_string:
                s = str(node.this.this).strip()
                if _DATE_ONLY_STR_RE.match(s):
                    return s
            return None

        flagged_ts: set[str] = set()
        for where_node in parsed.find_all(exp.Where):
            for node in where_node.walk():
                if isinstance(node, exp.LTE) and isinstance(node.this, exp.Column):
                    cname_l = (node.this.name or "").lower()
                    lit = _extract_date_only_literal(node.expression)
                    if cname_l in active_ts_cols and lit and cname_l not in flagged_ts:
                        flagged_ts.add(cname_l)
                        issues.append(
                            CriticIssue(
                                severity="error",
                                code="TIMESTAMP_BOUNDARY_TRUNCATION",
                                message=(
                                    f"Cột '{node.this.name}' có kiểu TIMESTAMP (gồm giờ phút giây). "
                                    f"Viết `<= '{lit}'` chỉ lấy tới 00:00:00 và làm rơi giao dịch trong ngày cuối! "
                                    f"Hãy đổi thành `CAST(\"{node.this.name}\" AS DATE) <= DATE '{lit}'`."
                                ),
                            )
                        )
                elif isinstance(node, exp.Between) and isinstance(node.this, exp.Column):
                    cname_l = (node.this.name or "").lower()
                    lit = _extract_date_only_literal(node.args.get("high"))
                    if cname_l in active_ts_cols and lit and cname_l not in flagged_ts:
                        flagged_ts.add(cname_l)
                        issues.append(
                            CriticIssue(
                                severity="error",
                                code="TIMESTAMP_BOUNDARY_TRUNCATION",
                                message=(
                                    f"Cột '{node.this.name}' có kiểu TIMESTAMP (gồm giờ phút giây). "
                                    f"`BETWEEN ... AND '{lit}'` chỉ lấy tới 00:00:00 và làm rơi giao dịch trong ngày cuối! "
                                    f"Hãy đổi thành `CAST(\"{node.this.name}\" AS DATE) BETWEEN ... AND DATE '{lit}'`."
                                ),
                            )
                        )

    # 7. Fan-out Join Overcounting Invariant: joining a many_to_many/one_to_many pair with top-level SUM and no CTE
    has_sum = parsed.find(exp.Sum) is not None
    if has_sum and not has_cte and len(tables_used) >= 2:
        norm_ts = [t.lower().removeprefix("_dm_dedup_") for t in tables_used]
        for i in range(len(norm_ts)):
            for j in range(i + 1, len(norm_ts)):
                if (norm_ts[i], norm_ts[j]) in fanout_pairs or (norm_ts[j], norm_ts[i]) in fanout_pairs:
                    issues.append(
                        CriticIssue(
                            severity="error",
                            code="FANOUT_OVERCOUNT_RISK",
                            message=(
                                f"Join trực tiếp '{norm_ts[i]}' và '{norm_ts[j]}' có nguy cơ nhân đôi dòng khi SUM. "
                                f"Hãy tổng hợp trước trong CTE (WITH ...) rồi mới JOIN."
                            ),
                        )
                    )

    has_blocking_error = any(i.severity == "error" for i in issues)
    return SQLCriticReport(passed=not has_blocking_error, issues=issues)
