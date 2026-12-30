"""Strict Row-Level Merge & Impact Preview (Zero content-hash fallback; supports row_upsert & order_group_replace)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

_PK_CANDIDATE_RE = re.compile(
    r"^(id|.*_id|ma_.*|.*_code|.*_no|sku|so_hd|so_ct|invoice_no|order_no)$",
    re.IGNORECASE,
)
_ORDER_KEY_CANDIDATE_RE = re.compile(
    r"^(order_id|order_no|invoice_no|invoice_id|ma_don|ma_dh|ma_hoa_don|so_hd|so_don)$",
    re.IGNORECASE,
)


def auto_detect_business_keys(
    prior_parquet_path: Path,
    incoming_parquet_path: Path,
) -> tuple[list[str] | None, str | None]:
    """Empirically detect a stable business key (PK or order_key) shared by prior & incoming Parquet.

    Zero content-hash fallback:
    - Returns `([col], None)` ONLY when a key-named column is 100% non-null AND 100% unique in BOTH files.
    - Otherwise returns `(None, order_col)` ONLY when an order-key-named column is 100% non-null in BOTH files.
    - Otherwise returns `(None, None)` (caller must fail-closed on upsert / fall back to confirmed full_replace).
    """
    con = duckdb.connect(":memory:")
    try:
        p_cols = [
            str(r[0])
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(prior_parquet_path)]).fetchall()
        ]
        i_cols = {
            str(r[0])
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchall()
        }
        shared = [c for c in p_cols if c in i_cols and not c.startswith("_dm_")]
        candidates = [c for c in shared if _PK_CANDIDATE_RE.match(c)]
        if not candidates:
            return None, None

        p_cnt = int(con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(prior_parquet_path)]).fetchone()[0])
        i_cnt = int(con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchone()[0])
        if p_cnt == 0 or i_cnt == 0:
            return None, None

        # Prioritize explicit order/primary IDs first
        candidates.sort(key=lambda c: (0 if _ORDER_KEY_CANDIDATE_RE.match(c) else 1, p_cols.index(c)))
        order_fallback: str | None = None
        for col in candidates:
            qc = _quote_ident(col)
            p_nn, p_dist = con.execute(
                f"SELECT COUNT({qc}), COUNT(DISTINCT {qc}) FROM read_parquet(?)",
                [str(prior_parquet_path)],
            ).fetchone()
            i_nn, i_dist = con.execute(
                f"SELECT COUNT({qc}), COUNT(DISTINCT {qc}) FROM read_parquet(?)",
                [str(incoming_parquet_path)],
            ).fetchone()
            if int(p_nn) == p_cnt and int(i_nn) == i_cnt:
                if int(p_dist) == p_cnt and int(i_dist) == i_cnt:
                    return [col], None
                if order_fallback is None and _ORDER_KEY_CANDIDATE_RE.match(col):
                    order_fallback = col
        return None, order_fallback
    finally:
        con.close()


class UnsupportedUpsertError(ValueError):
    """Raised when incremental upsert is requested on a table lacking both a unique PK and an order key."""


class DataReductionConfirmationRequired(ValueError):
    """Raised when an upload would reduce row count or date coverage without explicit confirmation."""


@dataclass
class MergeResult:
    table_name: str
    strategy: str  # "row_upsert" | "order_group_replace" | "full_replace"
    business_key_cols: list[str]
    version_column: str | None
    prior_rows: int
    incoming_rows: int
    merged_rows: int
    inserted_rows: int
    updated_rows: int
    unchanged_rows: int
    deleted_rows: int
    skipped_stale_incoming_rows: int = 0

    @property
    def incoming_accounted_ok(self) -> bool:
        """Verify incoming valid rows == inserted + updated + unchanged + skipped_stale."""
        return (
            self.inserted_rows
            + self.updated_rows
            + self.unchanged_rows
            + self.skipped_stale_incoming_rows
        ) == self.incoming_rows

    @property
    def table_balance_ok(self) -> bool:
        """Verify merged_rows == prior_rows + inserted_rows - deleted_rows."""
        if self.strategy == "full_replace":
            return self.merged_rows == self.incoming_rows
        return self.merged_rows == (self.prior_rows + self.inserted_rows - self.deleted_rows)


@dataclass
class TableIngestPreview:
    table_name: str
    recommended_mode: str  # "row_upsert" | "order_group_replace" | "full_replace"
    prior_rows: int
    incoming_rows: int
    projected_merged_rows: int
    will_insert: int
    will_update: int
    will_delete: int
    prior_date_min: str | None
    prior_date_max: str | None
    incoming_date_min: str | None
    incoming_date_max: str | None
    reduces_row_count: bool
    reduces_date_coverage: bool
    requires_confirmation: bool
    warnings: list[str] = field(default_factory=list)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _esc_path(path: Path) -> str:
    return str(path).replace("'", "''")


def detect_version_column(columns: list[str], explicit_version_col: str | None = None) -> str | None:
    """Resolve an explicit or standard timestamp version column (e.g. updated_at / ngay_cap_nhat)."""
    col_set = {c.lower(): c for c in columns}
    if explicit_version_col:
        return col_set.get(explicit_version_col.lower())
    for cand in (
        "updated_at",
        "modified_at",
        "last_modified",
        "ngay_cap_nhat",
        "thoi_gian_cap_nhat",
        "ngay_sua",
        "thoi_gian_sua",
    ):
        if cand in col_set:
            return col_set[cand]
    return None


def preview_table_ingest(
    *,
    table_name: str,
    prior_parquet_path: Path | None,
    incoming_parquet_path: Path,
    primary_key_cols: list[str] | None = None,
    order_key_col: str | None = None,
    version_column: str | None = None,
    prior_date_min: str | None = None,
    prior_date_max: str | None = None,
    incoming_date_min: str | None = None,
    incoming_date_max: str | None = None,
    requested_mode: str | None = None,
) -> TableIngestPreview:
    """Dry-run impact preview recommending load mode and flagging row/date reductions."""
    con = duckdb.connect(":memory:")
    try:
        inc_rows = int(
            con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchone()[0]
        )
        if prior_parquet_path is None or not prior_parquet_path.exists():
            return TableIngestPreview(
                table_name=table_name,
                recommended_mode="full_replace",
                prior_rows=0,
                incoming_rows=inc_rows,
                projected_merged_rows=inc_rows,
                will_insert=inc_rows,
                will_update=0,
                will_delete=0,
                prior_date_min=None,
                prior_date_max=None,
                incoming_date_min=incoming_date_min,
                incoming_date_max=incoming_date_max,
                reduces_row_count=False,
                reduces_date_coverage=False,
                requires_confirmation=False,
            )

        prior_cols = [
            r[0]
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(prior_parquet_path)]).fetchall()
        ]
        inc_cols = [
            r[0]
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchall()
        ]
        prior_rows = int(
            con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(prior_parquet_path)]).fetchone()[0]
        )

        valid_pk = [k for k in (primary_key_cols or []) if k in prior_cols and k in inc_cols]
        has_order_key = bool(order_key_col and order_key_col in prior_cols and order_key_col in inc_cols)

        # Recommend safest mode based on key availability and date overlap
        warnings: list[str] = []
        if valid_pk:
            rec_mode = "row_upsert"
        elif has_order_key:
            rec_mode = "order_group_replace"
        else:
            rec_mode = "full_replace"
            warnings.append(
                f"Bảng '{table_name}' không có khóa duy nhất (PK) hay khóa đơn (order_id) ổn định — "
                f"không hỗ trợ incremental upsert, chỉ hỗ trợ full_replace."
            )

        mode = requested_mode or rec_mode
        if mode == "full_replace":
            will_insert = inc_rows
            will_update = 0
            will_delete = prior_rows
            projected_merged = inc_rows
            reduces_dates = bool(
                prior_date_min and incoming_date_min and incoming_date_min > prior_date_min
            ) or bool(prior_date_max and incoming_date_max and incoming_date_max < prior_date_max)
        else:
            # Compute dry-run merge counts in memory without writing files
            import tempfile

            with tempfile.TemporaryDirectory(prefix="dm_preview_") as td:
                res = merge_silver_parquet_tables(
                    table_name=table_name,
                    prior_parquet_path=prior_parquet_path,
                    incoming_parquet_path=incoming_parquet_path,
                    output_parquet_path=Path(td) / "preview.parquet",
                    primary_key_cols=valid_pk if mode == "row_upsert" else None,
                    order_key_col=order_key_col if mode == "order_group_replace" else None,
                    version_column=version_column,
                )
            will_insert = res.inserted_rows
            will_update = res.updated_rows
            will_delete = res.deleted_rows
            projected_merged = res.merged_rows
            reduces_dates = False

        reduces_rows = projected_merged < prior_rows
        if reduces_rows:
            warnings.append(
                f"Chế độ '{mode}' sẽ giảm tổng số dòng bảng '{table_name}' từ {prior_rows:,} xuống {projected_merged:,}."
            )
        if reduces_dates:
            warnings.append(
                f"Khoảng ngày bảng '{table_name}' bị thu hẹp từ {prior_date_min}..{prior_date_max} "
                f"thành {incoming_date_min}..{incoming_date_max}."
            )

        return TableIngestPreview(
            table_name=table_name,
            recommended_mode=rec_mode,
            prior_rows=prior_rows,
            incoming_rows=inc_rows,
            projected_merged_rows=projected_merged,
            will_insert=will_insert,
            will_update=will_update,
            will_delete=will_delete,
            prior_date_min=prior_date_min,
            prior_date_max=prior_date_max,
            incoming_date_min=incoming_date_min,
            incoming_date_max=incoming_date_max,
            reduces_row_count=reduces_rows,
            reduces_date_coverage=reduces_dates,
            requires_confirmation=(reduces_rows or reduces_dates),
            warnings=warnings,
        )
    finally:
        con.close()


def merge_silver_parquet_tables(
    *,
    table_name: str,
    prior_parquet_path: Path,
    incoming_parquet_path: Path,
    output_parquet_path: Path,
    primary_key_cols: list[str] | None = None,
    order_key_col: str | None = None,
    version_column: str | None = None,
) -> MergeResult:
    """Strictly merge existing Silver Parquet + incoming Silver batch.

    Invariants (Zero-Overfit Production Spec):
    1. NO content-hash fallback: if neither unique PK nor order_key_col exists -> raise UnsupportedUpsertError.
    2. Unique PK present -> `row_upsert` (SCD-1): version_column DESC NULLS LAST, then incoming batch wins.
    3. Only `order_key_col` present (multi-line order table without line_id) -> `order_group_replace`:
       replaces the ENTIRE group of rows for each incoming order_key (unless prior order_group has strictly
       newer MAX(version_column), protecting against accidental upload of stale files!).
    4. Exact accounting:
       - incoming_rows == inserted + updated + unchanged + skipped_stale_incoming_rows
       - merged_rows == prior_rows + inserted - deleted
    """
    con = duckdb.connect(":memory:")
    try:
        prior_cols = [
            r[0]
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(prior_parquet_path)]).fetchall()
        ]
        inc_cols = [
            r[0]
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchall()
        ]

        union_cols: list[str] = list(inc_cols)
        for c in prior_cols:
            if c not in union_cols:
                union_cols.append(c)

        prior_set = set(prior_cols)
        inc_set = set(inc_cols)
        biz_cols = [c for c in union_cols if not c.startswith("_dm_")]

        valid_pk = [k for k in (primary_key_cols or []) if k in prior_set and k in inc_set]
        valid_order_key = order_key_col if (order_key_col and order_key_col in prior_set and order_key_col in inc_set) else None

        if not valid_pk and not valid_order_key:
            raise UnsupportedUpsertError(
                f"UNSUPPORTED_UPSERT_NO_STABLE_KEY: Bảng '{table_name}' không có khóa duy nhất (PK) "
                f"hay khóa đơn hàng (order_id) ổn định. Không dùng content-hash fallback vì đơn đổi trạng thái "
                f"sẽ bị chèn trùng; hãy dùng full_replace hoặc khai báo business key."
            )

        ver_col = detect_version_column(union_cols, explicit_version_col=version_column)
        if ver_col and (ver_col not in prior_set or ver_col not in inc_set):
            ver_col = None

        prior_cnt = int(
            con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(prior_parquet_path)]).fetchone()[0]
        )
        inc_cnt = int(
            con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(incoming_parquet_path)]).fetchone()[0]
        )

        def _select_aligned(src_path: Path, src_cols: set[str], batch_rank: int) -> str:
            exprs = [
                (_quote_ident(c) if c in src_cols else f"NULL AS {_quote_ident(c)}")
                for c in union_cols
            ]
            exprs.append(f"{batch_rank} AS _dm_merge_batch")
            exprs.append("row_number() OVER () AS _dm_merge_seq")
            return f"SELECT {', '.join(exprs)} FROM read_parquet('{_esc_path(src_path)}')"

        prior_sql = _select_aligned(prior_parquet_path, prior_set, batch_rank=0)
        inc_sql = _select_aligned(incoming_parquet_path, inc_set, batch_rank=1)
        out_cols_sql = ", ".join(_quote_ident(c) for c in union_cols)

        # ---- STRATEGY A: Unique Primary Key -> Row-Level SCD-1 Upsert (version_col DESC -> incoming wins) ----
        if valid_pk:
            strategy = "row_upsert"
            key_sql = ", ".join(_quote_ident(k) for k in valid_pk)
            non_key_biz = [c for c in biz_cols if c not in valid_pk]
            ver_order = f"{_quote_ident(ver_col)} DESC NULLS LAST, " if ver_col else ""

            # First deduplicate within incoming batch itself if incoming contains internal dup keys
            dedup_prior_cte = f"""
                p_dedup AS (
                    SELECT * FROM (
                        SELECT *, row_number() OVER (
                            PARTITION BY {key_sql}
                            ORDER BY {ver_order}_dm_merge_seq DESC
                        ) AS _rn FROM ({prior_sql})
                    ) WHERE _rn = 1
                )
            """
            dedup_inc_cte = f"""
                i_dedup AS (
                    SELECT * FROM (
                        SELECT *, row_number() OVER (
                            PARTITION BY {key_sql}
                            ORDER BY {ver_order}_dm_merge_seq DESC
                        ) AS _rn FROM ({inc_sql})
                    ) WHERE _rn = 1
                )
            """
            inc_internal_dups = inc_cnt - int(
                con.execute(f"WITH {dedup_inc_cte} SELECT COUNT(*) FROM i_dedup").fetchone()[0]
            )
            prior_internal_dups = prior_cnt - int(
                con.execute(f"WITH {dedup_prior_cte} SELECT COUNT(*) FROM p_dedup").fetchone()[0]
            )

            join_pred = " AND ".join(
                f"p.{_quote_ident(k)} IS NOT DISTINCT FROM i.{_quote_ident(k)}" for k in valid_pk
            )
            diff_pred = (
                " OR ".join(f"p.{_quote_ident(c)} IS DISTINCT FROM i.{_quote_ident(c)}" for c in non_key_biz)
                if non_key_biz
                else "FALSE"
            )
            if ver_col:
                qv = _quote_ident(ver_col)
                inc_is_stale = f"(p.{qv} IS NOT NULL AND i.{qv} IS NOT NULL AND p.{qv} > i.{qv})"
            else:
                inc_is_stale = "FALSE"

            stats_row = con.execute(
                f"""
                WITH {dedup_prior_cte}, {dedup_inc_cte}
                SELECT
                    SUM(CASE WHEN p.{_quote_ident(valid_pk[0])} IS NULL THEN 1 ELSE 0 END) AS inserted_cnt,
                    SUM(CASE WHEN p.{_quote_ident(valid_pk[0])} IS NOT NULL AND ({inc_is_stale}) THEN 1 ELSE 0 END) AS stale_cnt,
                    SUM(CASE WHEN p.{_quote_ident(valid_pk[0])} IS NOT NULL AND NOT ({inc_is_stale}) AND ({diff_pred}) THEN 1 ELSE 0 END) AS updated_cnt,
                    SUM(CASE WHEN p.{_quote_ident(valid_pk[0])} IS NOT NULL AND NOT ({inc_is_stale}) AND NOT ({diff_pred}) THEN 1 ELSE 0 END) AS unchanged_cnt
                FROM i_dedup i
                LEFT JOIN p_dedup p ON {join_pred}
                """
            ).fetchone()
            inserted = int(stats_row[0] or 0)
            skipped_stale = int(stats_row[1] or 0) + inc_internal_dups
            updated = int(stats_row[2] or 0)
            unchanged = int(stats_row[3] or 0)
            deleted = prior_internal_dups

            merged_query = f"""
                WITH {dedup_prior_cte}, {dedup_inc_cte},
                combined AS (
                    SELECT {out_cols_sql}, _dm_merge_batch, _dm_merge_seq FROM p_dedup
                    UNION ALL BY NAME
                    SELECT {out_cols_sql}, _dm_merge_batch, _dm_merge_seq FROM i_dedup
                ),
                ranked AS (
                    SELECT *,
                           row_number() OVER (
                               PARTITION BY {key_sql}
                               ORDER BY {ver_order}_dm_merge_batch DESC, _dm_merge_seq DESC
                           ) AS _dm_rn
                    FROM combined
                )
                SELECT {out_cols_sql}
                FROM ranked
                WHERE _dm_rn = 1
            """
            arrow_tbl: pa.Table = con.cursor().sql(merged_query).to_arrow_table()
            output_parquet_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(arrow_tbl, output_parquet_path, compression="snappy")

            return MergeResult(
                table_name=table_name,
                strategy=strategy,
                business_key_cols=valid_pk,
                version_column=ver_col,
                prior_rows=prior_cnt,
                incoming_rows=inc_cnt,
                merged_rows=arrow_tbl.num_rows,
                inserted_rows=inserted,
                updated_rows=updated,
                unchanged_rows=unchanged,
                deleted_rows=deleted,
                skipped_stale_incoming_rows=skipped_stale,
            )

        # ---- STRATEGY B: order_key_col without line_id -> Atomic Order-Group Replace ----
        assert valid_order_key is not None
        strategy = "order_group_replace"
        qk = _quote_ident(valid_order_key)

        if ver_col:
            qv = _quote_ident(ver_col)
            group_decision_cte = f"""
                p_raw AS ({prior_sql}),
                i_raw AS ({inc_sql}),
                p_grp AS (SELECT {qk} AS k, COUNT(*) AS p_cnt, MAX({qv}) AS p_ver FROM p_raw GROUP BY 1),
                i_grp AS (SELECT {qk} AS k, COUNT(*) AS i_cnt, MAX({qv}) AS i_ver FROM i_raw GROUP BY 1),
                decisions AS (
                    SELECT
                        i_grp.k,
                        i_grp.i_cnt,
                        COALESCE(p_grp.p_cnt, 0) AS p_cnt,
                        CASE
                            WHEN p_grp.k IS NULL THEN 'insert'
                            WHEN p_grp.p_ver IS NOT NULL AND i_grp.i_ver IS NOT NULL AND p_grp.p_ver > i_grp.i_ver THEN 'stale_skip'
                            ELSE 'replace'
                        END AS action
                    FROM i_grp
                    LEFT JOIN p_grp ON i_grp.k IS NOT DISTINCT FROM p_grp.k
                )
            """
        else:
            group_decision_cte = f"""
                p_raw AS ({prior_sql}),
                i_raw AS ({inc_sql}),
                p_grp AS (SELECT {qk} AS k, COUNT(*) AS p_cnt FROM p_raw GROUP BY 1),
                i_grp AS (SELECT {qk} AS k, COUNT(*) AS i_cnt FROM i_raw GROUP BY 1),
                decisions AS (
                    SELECT
                        i_grp.k,
                        i_grp.i_cnt,
                        COALESCE(p_grp.p_cnt, 0) AS p_cnt,
                        CASE WHEN p_grp.k IS NULL THEN 'insert' ELSE 'replace' END AS action
                    FROM i_grp
                    LEFT JOIN p_grp ON i_grp.k IS NOT DISTINCT FROM p_grp.k
                )
            """

        stat = con.execute(
            f"""
            WITH {group_decision_cte}
            SELECT
                COALESCE(SUM(CASE WHEN action = 'insert' THEN i_cnt ELSE 0 END), 0) AS new_order_rows,
                COALESCE(SUM(CASE WHEN action = 'replace' THEN i_cnt ELSE 0 END), 0) AS repl_inc_rows,
                COALESCE(SUM(CASE WHEN action = 'replace' THEN p_cnt ELSE 0 END), 0) AS repl_prior_rows,
                COALESCE(SUM(CASE WHEN action = 'stale_skip' THEN i_cnt ELSE 0 END), 0) AS stale_rows
            FROM decisions
            """
        ).fetchone()
        new_order_rows = int(stat[0] or 0)
        repl_inc_rows = int(stat[1] or 0)
        repl_prior_rows = int(stat[2] or 0)
        stale_rows = int(stat[3] or 0)

        # Row-balance accounting:
        # replaced orders contribute `repl_inc_rows` replacing `repl_prior_rows`:
        # net inserted rows = new_order_rows + max(0, repl_inc_rows - repl_prior_rows)
        # net deleted rows  = max(0, repl_prior_rows - repl_inc_rows)
        # updated rows      = min(repl_inc_rows, repl_prior_rows)
        updated = min(repl_inc_rows, repl_prior_rows)
        extra_repl_inserts = max(0, repl_inc_rows - repl_prior_rows)
        inserted = new_order_rows + extra_repl_inserts
        deleted = max(0, repl_prior_rows - repl_inc_rows)
        unchanged = 0

        merged_query = f"""
            WITH {group_decision_cte},
            kept_prior AS (
                SELECT {out_cols_sql}
                FROM p_raw
                WHERE {qk} NOT IN (SELECT k FROM decisions WHERE action = 'replace' AND k IS NOT NULL)
            ),
            accepted_inc AS (
                SELECT {out_cols_sql}
                FROM i_raw
                WHERE {qk} IN (SELECT k FROM decisions WHERE action IN ('insert', 'replace') AND k IS NOT NULL)
                   OR ({qk} IS NULL AND EXISTS (SELECT 1 FROM decisions WHERE k IS NULL AND action IN ('insert', 'replace')))
            )
            SELECT {out_cols_sql} FROM kept_prior
            UNION ALL
            SELECT {out_cols_sql} FROM accepted_inc
        """
        arrow_tbl = con.cursor().sql(merged_query).to_arrow_table()
        output_parquet_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(arrow_tbl, output_parquet_path, compression="snappy")

        return MergeResult(
            table_name=table_name,
            strategy=strategy,
            business_key_cols=[valid_order_key],
            version_column=ver_col,
            prior_rows=prior_cnt,
            incoming_rows=inc_cnt,
            merged_rows=arrow_tbl.num_rows,
            inserted_rows=inserted,
            updated_rows=updated,
            unchanged_rows=unchanged,
            deleted_rows=deleted,
            skipped_stale_incoming_rows=stale_rows,
        )
    finally:
        con.close()
