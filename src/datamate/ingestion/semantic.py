"""Gold Semantic Layer inference: PK/FK/Grain detection, duplicate audit, fan-out guards, and MDL/YAML export."""

from __future__ import annotations

import re
from typing import Any

import duckdb

from datamate.core.contracts.data import (
    NegativeGuardrail,
    SemanticRelationship,
    SemanticTableSpec,
    SilverTableArtifact,
    WorkspaceSemanticModel,
)

# Canonical key-family regexes for cross-table FK discovery
_KEY_FAMILY_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("order_id", re.compile(r"^(ma_don|ma_don_hang|ma_hoa_don|ma_hd|ma_bill|so_hoa_don|so_hd|order_id)$", re.I)),
    ("purchase_id", re.compile(r"^(ma_phieu_nhap|so_phieu_nhap|ma_nhap_hang|so_phieu|ma_phieu)$", re.I)),
    ("product_id", re.compile(r"^(ma_hang|ma_hang_hoa|ma_san_pham|ma_sp|ma_thuoc|product_id|sku)$", re.I)),
    ("customer_id", re.compile(r"^(ma_kh|ma_khach|ma_khach_hang|customer_id)$", re.I)),
    ("supplier_id", re.compile(r"^(ma_ncc|ma_nha_cung_cap|supplier_id)$", re.I)),
    ("batch_id", re.compile(r"^(ma_lo|so_lo|batch_id|lot_id)$", re.I)),
    ("staff_id", re.compile(r"^(ma_nv|ma_nhan_vien|nguoi_ban|staff_id)$", re.I)),
    ("branch_id", re.compile(r"^(ma_chi_nhanh|ma_cn|branch_id)$", re.I)),
    ("product_name", re.compile(r"^(ten_hang|ten_hang_hoa|ten_san_pham|ten_sp|ten_mon|ten_mat_hang|hang|hang_hoa|mat_hang|san_pham)$", re.I)),
    ("customer_name", re.compile(r"^(ten_kh|ten_khach|ten_khach_hang|khach_hang|khach|ben_mua)$", re.I)),
    ("supplier_name", re.compile(r"^(nha_cung_cap|ten_ncc|ncc)$", re.I)),
]

_LINE_SEQ_COL_RE = re.compile(r"^(stt|so_thu_tu|line_no|line_id)$", re.I)
_MEASURE_COL_RE = re.compile(
    r"(tien|gia|tri_gia|amount|so_luong|sl|sluong|ton|no|chiet_khau|giam_gia|thue|vat|phi|von|lai|chi_phi|he_so|so_tien|da_tra|chua_tra|phai_thu)",
    re.I,
)

# Table role patterns (specific entity/sub-table patterns BEFORE generic order/ban_hang patterns!)
_TABLE_ROLE_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("order_batch_link", re.compile(r"(chi_tiet.*lo|don_hang_lo|ban_theo_lo)", re.I)),
    ("purchase_line", re.compile(r"(chi_tiet_nhap|nhap_hang_chi_tiet)", re.I)),
    ("purchase_header", re.compile(r"(phieu_nhap|nhap_hang)", re.I)),
    ("medicine_catalog", re.compile(r"(thuoc)", re.I)),
    ("unit_conversion", re.compile(r"(don_vi|quy_doi)", re.I)),
    ("batch_lot", re.compile(r"(lo_hang)", re.I)),
    ("stock_ledger", re.compile(r"(the_kho)", re.I)),
    ("inventory_snapshot", re.compile(r"(ton_kho)", re.I)),
    ("price_history", re.compile(r"(lich_su_gia|bang_gia)", re.I)),
    ("payment_ledger", re.compile(r"(thanh_toan|phieu_thu|so_quy|cong_no)", re.I)),
    ("return_ledger", re.compile(r"(tra_hang)", re.I)),
    ("delivery_ledger", re.compile(r"(giao_hang)", re.I)),
    ("expense_ledger", re.compile(r"(chi_phi)", re.I)),
    ("customer_catalog", re.compile(r"(khach_hang)", re.I)),
    ("supplier_catalog", re.compile(r"(nha_cung_cap)", re.I)),
    ("staff_catalog", re.compile(r"(nhan_vien)", re.I)),
    ("branch_catalog", re.compile(r"(chi_nhanh)", re.I)),
    ("product_catalog", re.compile(r"(^|_)(san_pham|hang_hoa|danh_muc)($|_)", re.I)),
    ("order_line", re.compile(r"(chi_tiet_don|chi_tiet_hoa_don|hoa_don_chi_tiet|don_hang_chi_tiet|so_chi_tiet_ban|so_ban_hang)", re.I)),
    ("order_header", re.compile(r"(hoa_don|don_hang)", re.I)),
    ("order_line", re.compile(r"(ban_hang)", re.I)),
]


def _classify_key_family(col_name: str) -> str | None:
    for family, pat in _KEY_FAMILY_PATTERNS:
        if pat.match(col_name):
            return family
    return None


def _classify_table_role(tbl: SilverTableArtifact) -> str:
    col_set = {c.name for c in tbl.columns}
    has_product = any(_classify_key_family(c) in ("product_id", "product_name") for c in col_set)
    has_order = any(_classify_key_family(c) == "order_id" for c in col_set)

    for role, pat in _TABLE_ROLE_PATTERNS:
        if pat.search(tbl.table_name):
            # Disambiguate flat sales table with product columns vs pure header table
            if role == "order_header" and has_product:
                return "order_line"
            return role
    if has_order and has_product:
        return "order_line"
    if has_order:
        return "order_header"
    return "other"


def _infer_table_semantics(
    con: duckdb.DuckDBPyConnection, tbl: SilverTableArtifact
) -> SemanticTableSpec:
    safe_t = tbl.table_name.replace('"', '""')
    role = _classify_table_role(tbl)
    row_cnt = tbl.row_count

    date_cols: list[str] = []
    measure_cols: list[str] = []
    dim_cols: list[str] = []
    order_key_col: str | None = None
    line_seq_col: str | None = None
    product_key_col: str | None = None
    purchase_key_col: str | None = None

    for c in tbl.columns:
        if c.is_empty_column or c.name.startswith("_dm_"):
            continue
        fam = _classify_key_family(c.name)
        # ma_phieu/so_phieu are purchase keys only in purchasing tables; sales tables use them as order keys.
        if (
            fam == "purchase_id"
            and role in ("order_header", "order_line", "order_batch_link")
            and c.name.lower() in ("ma_phieu", "so_phieu")
        ):
            fam = "order_id"
        if fam == "order_id" and order_key_col is None:
            order_key_col = c.name
        elif fam == "purchase_id" and purchase_key_col is None:
            purchase_key_col = c.name
        elif fam in ("product_id", "product_name") and product_key_col is None:
            product_key_col = c.name
        if _LINE_SEQ_COL_RE.match(c.name) and line_seq_col is None:
            line_seq_col = c.name

        if c.inferred_type in ("date", "timestamp"):
            date_cols.append(c.name)
        elif c.inferred_type in ("integer", "float") and _MEASURE_COL_RE.search(c.name):
            measure_cols.append(c.name)
        else:
            dim_cols.append(c.name)

    # 1. Single-column Primary Key candidates (non-null & >=99.5% unique, excluding float/date measures)
    pk_candidates: list[list[str]] = []
    pk_scored: list[tuple[int, list[str]]] = []
    if row_cnt > 0:
        for c in tbl.columns:
            if c.is_empty_column or c.null_count > 0:
                continue
            if c.inferred_type in ("float", "boolean", "date", "timestamp"):
                continue
            uniq_ratio = c.distinct_count / row_cnt
            if uniq_ratio >= 0.995:
                fam = _classify_key_family(c.name)
                if fam is not None and fam.endswith("_id"):
                    prio = 0
                elif c.name.startswith(("ma_", "id", "so_")) and "dien_thoai" not in c.name:
                    prio = 1
                elif fam is not None:
                    prio = 2
                else:
                    prio = 3
                pk_scored.append((prio, [c.name]))
        pk_scored.sort(key=lambda x: x[0])
        pk_candidates = [cols for _, cols in pk_scored[:2]]

        # 2. Composite PK candidates when no single-column PK exists (e.g., order_id + stt or order_id + product)
        if not pk_candidates:
            doc_key = order_key_col or purchase_key_col
            pair_candidates: list[tuple[str, str]] = []
            if doc_key and line_seq_col:
                pair_candidates.append((doc_key, line_seq_col))
            if doc_key and product_key_col:
                pair_candidates.append((doc_key, product_key_col))
            for c1, c2 in pair_candidates:
                sc1, sc2 = c1.replace('"', '""'), c2.replace('"', '""')
                dist_pair = con.execute(
                    f'SELECT COUNT(*) FROM (SELECT DISTINCT "{sc1}", "{sc2}" FROM "{safe_t}")'
                ).fetchone()[0]
                if dist_pair / row_cnt >= 0.995:
                    pk_candidates.append([c1, c2])
                    break

    # 3. Avg rows per order (to detect header vs line grain empirically)
    avg_rows_per_order: float | None = None
    if order_key_col and row_cnt > 0:
        okey_profile = next((c for c in tbl.columns if c.name == order_key_col), None)
        if okey_profile and okey_profile.distinct_count > 0:
            avg_rows_per_order = round(row_cnt / okey_profile.distinct_count, 2)

    # 3b. Empirical PER_ORDER vs PER_LINE measure scope detection (multi-line order tables only, zero regex)
    order_level_cols: list[str] = []
    line_level_cols: list[str] = []
    if order_key_col and avg_rows_per_order is not None and avg_rows_per_order > 1.05 and measure_cols:
        safe_okey = order_key_col.replace('"', '""')
        col_distinct_map = {c.name: c.distinct_count for c in tbl.columns}
        for mcol in measure_cols:
            if col_distinct_map.get(mcol, 0) <= 5:
                continue
            safe_m = mcol.replace('"', '""')
            row_stat = con.execute(
                f'''
                WITH grp AS (
                    SELECT
                        "{safe_okey}" AS k,
                        COUNT(*) AS n_rows,
                        COUNT("{safe_m}") AS n_nn,
                        MIN("{safe_m}") AS mn,
                        MAX("{safe_m}") AS mx
                    FROM "{safe_t}"
                    WHERE "{safe_okey}" IS NOT NULL
                    GROUP BY 1
                    HAVING COUNT(*) >= 2 AND COUNT("{safe_m}") >= 2
                )
                SELECT
                    COUNT(*) AS multi_orders,
                    SUM(CASE WHEN mn = mx THEN 1 ELSE 0 END) AS const_orders,
                    COUNT(DISTINCT mn) AS distinct_order_vals
                FROM grp
                '''
            ).fetchone()
            if row_stat and row_stat[0] and int(row_stat[0]) >= 3:
                multi_cnt = int(row_stat[0])
                const_cnt = int(row_stat[1] or 0)
                dist_vals = int(row_stat[2] or 0)
                const_ratio = const_cnt / multi_cnt
                if const_ratio >= 0.95 and dist_vals >= 3:
                    order_level_cols.append(mcol)
                elif const_ratio <= 0.70:
                    line_level_cols.append(mcol)

    # 4. Exact duplicate row audit across all non-empty business columns
    biz_cols = [c.name for c in tbl.columns if not c.is_empty_column and not c.name.startswith("_dm_")]
    exact_dups = 0
    if row_cnt > 1 and biz_cols:
        col_list = ", ".join(f'"{c.replace(chr(34), chr(34) * 2)}"' for c in biz_cols)
        dist_rows = con.execute(
            f'SELECT COUNT(*) FROM (SELECT DISTINCT {col_list} FROM "{safe_t}")'
        ).fetchone()[0]
        exact_dups = max(0, row_cnt - int(dist_rows))

    # Rulebook §8 duplicate policy: tables with order_id deduplicate identical rows within same order
    dup_policy = "dedup_within_order" if (order_key_col is not None) else "keep_all"

    # 5. Human & LLM-readable grain description
    if pk_candidates and len(pk_candidates[0]) == 1:
        grain = f"1 row per unique {pk_candidates[0][0]}"
    elif pk_candidates and len(pk_candidates[0]) == 2:
        extra = f" (avg {avg_rows_per_order} lines/order)" if avg_rows_per_order else ""
        grain = f"1 row per ({pk_candidates[0][0]}, {pk_candidates[0][1]}){extra}"
    elif order_key_col and avg_rows_per_order is not None:
        if avg_rows_per_order <= 1.01:
            grain = f"1 row per order ({order_key_col})"
        else:
            grain = f"line-item grain: avg {avg_rows_per_order} rows per {order_key_col}"
    else:
        grain = "flat event/record log (no single unique key column)"

    return SemanticTableSpec(
        table_name=tbl.table_name,
        table_role=role,
        grain=grain,
        row_count=row_cnt,
        primary_key_candidates=pk_candidates[:2],
        order_key_column=order_key_col,
        avg_rows_per_order=avg_rows_per_order,
        exact_duplicate_rows=exact_dups,
        duplicate_policy=dup_policy,
        date_columns=date_cols,
        measure_columns=measure_cols,
        order_level_columns=order_level_cols,
        line_level_columns=line_level_cols,
        dimension_columns=dim_cols,
        date_coverage_min=tbl.date_coverage_min,
        date_coverage_max=tbl.date_coverage_max,
    )


def _infer_relationships(
    con: duckdb.DuckDBPyConnection,
    silver_tables: list[SilverTableArtifact],
    table_specs: dict[str, SemanticTableSpec],
) -> list[SemanticRelationship]:
    """Empirically verify FK joins across tables in DuckDB and flag fan-out risks."""
    # Map key_family -> list of (table_name, col_name, distinct_count, row_count, is_unique)
    by_family: dict[str, list[tuple[str, str, int, int, bool]]] = {}
    for tbl in silver_tables:
        if tbl.row_count == 0:
            continue
        for c in tbl.columns:
            if c.is_empty_column or c.distinct_count == 0:
                continue
            fam = _classify_key_family(c.name)
            if fam is None:
                continue
            is_unique = (c.null_count == 0 and (c.distinct_count / tbl.row_count) >= 0.995)
            by_family.setdefault(fam, []).append(
                (tbl.table_name, c.name, c.distinct_count, tbl.row_count, is_unique)
            )

    relationships: list[SemanticRelationship] = []
    seen_pairs: set[tuple[str, str, str, str]] = set()

    for fam, entries in sorted(by_family.items()):
        if len(entries) < 2:
            continue
        # Only use name-based joins (product_name/customer_name) when tables lack ID-based join on same pair
        is_name_family = fam.endswith("_name")
        # If this key family has >=1 unique dimension hub table, skip redundant fact<->fact many_to_many edges
        has_unique_hub = any(e[4] for e in entries)

        for i in range(len(entries)):
            for j in range(i + 1, len(entries)):
                t1, c1, d1, r1, u1 = entries[i]
                t2, c2, d2, r2, u2 = entries[j]
                if t1 == t2:
                    continue
                if has_unique_hub and (not u1) and (not u2):
                    continue

                # Orient edge: prefer non-unique (fact) -> unique (dimension); else larger -> smaller
                if not u1 and u2:
                    src, dst = (t1, c1, d1, r1, u1), (t2, c2, d2, r2, u2)
                elif u1 and not u2:
                    src, dst = (t2, c2, d2, r2, u2), (t1, c1, d1, r1, u1)
                elif r1 >= r2:
                    src, dst = (t1, c1, d1, r1, u1), (t2, c2, d2, r2, u2)
                else:
                    src, dst = (t2, c2, d2, r2, u2), (t1, c1, d1, r1, u1)

                st, sc, sd, sr, su = src
                dt_name, dc, dd, dr, du = dst
                pair_key = (st, sc, dt_name, dc)
                if pair_key in seen_pairs:
                    continue

                # Skip name-based join if an ID-based relationship already links these two tables
                if is_name_family and any(
                    (r.from_table == st and r.to_table == dt_name)
                    or (r.from_table == dt_name and r.to_table == st)
                    for r in relationships
                ):
                    continue

                # Empirical overlap verification directly in DuckDB
                q_st, q_sc = st.replace('"', '""'), sc.replace('"', '""')
                q_dt, q_dc = dt_name.replace('"', '""'), dc.replace('"', '""')
                matched = con.execute(
                    f'''
                    SELECT COUNT(*) FROM (
                        SELECT DISTINCT CAST("{q_sc}" AS VARCHAR) AS k FROM "{q_st}" WHERE "{q_sc}" IS NOT NULL
                        INTERSECT
                        SELECT DISTINCT CAST("{q_dc}" AS VARCHAR) AS k FROM "{q_dt}" WHERE "{q_dc}" IS NOT NULL
                    )
                    '''
                ).fetchone()[0]
                matched = int(matched)
                min_denom = min(sd, dd)
                if min_denom == 0:
                    continue
                overlap = round(matched / min_denom, 4)
                min_hits = 1 if min_denom < 5 else 3
                if matched < min_hits or overlap < 0.30:
                    continue

                if su and du:
                    card = "one_to_one"
                    fanout = False
                elif not su and du:
                    card = "many_to_one"
                    fanout = False
                elif su and not du:
                    card = "one_to_many"
                    fanout = True
                else:
                    card = "many_to_many"
                    fanout = True

                warning: str | None = None
                if fanout:
                    warning = (
                        f"Joining '{st}' -> '{dt_name}' on {sc}={dc} is {card}: "
                        f"aggregate '{dt_name}' by {dc} before summing measures from '{st}' to prevent row fan-out."
                    )

                seen_pairs.add(pair_key)
                relationships.append(
                    SemanticRelationship(
                        from_table=st,
                        from_column=sc,
                        to_table=dt_name,
                        to_column=dc,
                        key_family=fam,
                        cardinality=card,
                        overlap_ratio=overlap,
                        matched_distinct_values=matched,
                        fanout_risk=fanout,
                        join_warning=warning,
                    )
                )

    return relationships


def _infer_negative_guardrails(
    silver_tables: list[SilverTableArtifact],
    table_specs: list[SemanticTableSpec],
) -> list[NegativeGuardrail]:
    """Derive explicit missing-capability guardrails (Snowflake negative-categorization pattern)."""
    all_roles = {s.table_role for s in table_specs}
    all_cols = {
        c.name
        for t in silver_tables
        for c in t.columns
        if not c.is_empty_column
    }
    all_orig = " ".join(
        c.original_name.lower()
        for t in silver_tables
        for c in t.columns
        if not c.is_empty_column
    )

    guardrails: list[NegativeGuardrail] = []

    if "order_line" not in all_roles and not any(_classify_key_family(c) in ("product_id", "product_name") for c in all_cols):
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_LINE_ITEMS",
                domain="product_sales",
                reason="Dữ liệu chỉ có mức hoá đơn, không có chi tiết mặt hàng trong đơn.",
            )
        )

    has_cogs = any(re.search(r"(gia_von|von_luc_ban|cogs|cost)", c, re.I) for c in all_cols)
    if not has_cogs:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_COGS",
                domain="gross_profit",
                reason="Không có cột giá vốn (gia_von / GiaVonLucBan) nên không tính được lãi gộp.",
            )
        )

    if "expense_ledger" not in all_roles and not any(re.search(r"chi_phi", c, re.I) for c in all_cols):
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_EXPENSES",
                domain="net_profit",
                reason="Không có sổ chi phí vận hành nên không tính được lãi ròng.",
            )
        )

    if "inventory_snapshot" not in all_roles and "stock_ledger" not in all_roles and not any(
        re.search(r"(ton_cuoi|ton_kho)", c, re.I) for c in all_cols
    ):
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_INVENTORY",
                domain="inventory",
                reason="Không có bảng hoặc cột tồn kho.",
            )
        )

    if "purchase_header" not in all_roles and "purchase_line" not in all_roles:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_PURCHASES",
                domain="purchasing",
                reason="Không có dữ liệu phiếu nhập hàng / nhà cung cấp.",
            )
        )

    has_expiry = any(re.search(r"(han_su_dung|han_dung|hsd|expiry|ma_lo|so_lo)", c, re.I) for c in all_cols)
    if not has_expiry:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_BATCH_EXPIRY",
                domain="lot_expiry",
                reason="Không có dữ liệu lô hàng hoặc hạn sử dụng.",
            )
        )

    has_customer = any(_classify_key_family(c) in ("customer_id", "customer_name") for c in all_cols)
    if not has_customer:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_CUSTOMER_ID",
                domain="customer_analytics",
                reason="Không ghi nhận mã hoặc tên khách hàng trên giao dịch.",
            )
        )

    has_address = any(re.search(r"(dia_chi|address)", c, re.I) for c in all_cols) or "địa chỉ" in all_orig
    if not has_address:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_CUSTOMER_ADDRESS",
                domain="customer_geography",
                reason="Không có cột địa chỉ khách hàng.",
            )
        )

    has_debt = "payment_ledger" in all_roles or any(
        re.search(r"(con_no|chua_tra|con_phai_thu|da_tra|so_tien_thu)", c, re.I) for c in all_cols
    )
    if not has_debt:
        guardrails.append(
            NegativeGuardrail(
                code="MISSING_DEBT_TRACKING",
                domain="receivables_debt",
                reason="Không có dữ liệu công nợ hoặc lịch sử thu tiền.",
            )
        )

    return guardrails


def build_workspace_semantic_model(
    *,
    con: duckdb.DuckDBPyConnection,
    workspace_id: str,
    snapshot_id: str,
    silver_tables: list[SilverTableArtifact],
) -> WorkspaceSemanticModel:
    """Build complete Gold Semantic Model directly from materialized DuckDB tables."""
    specs = [_infer_table_semantics(con, tbl) for tbl in silver_tables]
    spec_map = {s.table_name: s for s in specs}
    relationships = _infer_relationships(con, silver_tables, spec_map)
    guardrails = _infer_negative_guardrails(silver_tables, specs)

    # Workspace-wide transactional date range (prefer order/sales tables if available)
    sales_mins = [s.date_coverage_min for s in specs if s.table_role in ("order_header", "order_line") and s.date_coverage_min]
    sales_maxs = [s.date_coverage_max for s in specs if s.table_role in ("order_header", "order_line") and s.date_coverage_max]
    all_mins = [s.date_coverage_min for s in specs if s.date_coverage_min]
    all_maxs = [s.date_coverage_max for s in specs if s.date_coverage_max]

    ws_min = min(sales_mins) if sales_mins else (min(all_mins) if all_mins else None)
    ws_max = max(sales_maxs) if sales_maxs else (max(all_maxs) if all_maxs else None)

    return WorkspaceSemanticModel(
        workspace_id=workspace_id,
        snapshot_id=snapshot_id,
        workspace_date_min=ws_min,
        workspace_date_max=ws_max,
        tables=specs,
        relationships=relationships,
        negative_guardrails=guardrails,
    )


def render_semantic_model_yaml(model: WorkspaceSemanticModel) -> str:
    """Render WorkspaceSemanticModel to clean, human-readable YAML (zero external dependencies)."""

    def _q(val: Any) -> str:
        if val is None:
            return "null"
        if isinstance(val, bool):
            return "true" if val else "false"
        if isinstance(val, (int, float)):
            return str(val)
        s = str(val).replace("\\", "\\\\").replace('"', '\\"')
        return f'"{s}"'

    lines: list[str] = [
        f"version: {_q(model.version)}",
        f"workspace_id: {_q(model.workspace_id)}",
        f"snapshot_id: {_q(model.snapshot_id)}",
        f"status: {_q(model.status)}",
        f"workspace_date_min: {_q(model.workspace_date_min)}",
        f"workspace_date_max: {_q(model.workspace_date_max)}",
        "tables:",
    ]
    for t in model.tables:
        lines.append(f"  - table_name: {_q(t.table_name)}")
        lines.append(f"    table_role: {_q(t.table_role)}")
        lines.append(f"    grain: {_q(t.grain)}")
        lines.append(f"    row_count: {t.row_count}")
        lines.append(f"    primary_key_candidates: {t.primary_key_candidates}")
        lines.append(f"    order_key_column: {_q(t.order_key_column)}")
        lines.append(f"    exact_duplicate_rows: {t.exact_duplicate_rows}")
        lines.append(f"    duplicate_policy: {_q(t.duplicate_policy)}")
        lines.append(f"    date_coverage_min: {_q(t.date_coverage_min)}")
        lines.append(f"    date_coverage_max: {_q(t.date_coverage_max)}")
        lines.append(f"    date_columns: {t.date_columns}")
        lines.append(f"    measure_columns: {t.measure_columns}")
        if t.order_level_columns:
            lines.append(f"    order_level_columns: {t.order_level_columns}")
        if t.line_level_columns:
            lines.append(f"    line_level_columns: {t.line_level_columns}")
        lines.append(f"    dimension_columns: {t.dimension_columns}")

    lines.append("relationships:")
    if not model.relationships:
        lines.append("  []")
    for r in model.relationships:
        lines.append(f"  - from: {_q(f'{r.from_table}.{r.from_column}')}")
        lines.append(f"    to: {_q(f'{r.to_table}.{r.to_column}')}")
        lines.append(f"    key_family: {_q(r.key_family)}")
        lines.append(f"    cardinality: {_q(r.cardinality)}")
        lines.append(f"    overlap_ratio: {r.overlap_ratio}")
        lines.append(f"    matched_distinct_values: {r.matched_distinct_values}")
        lines.append(f"    fanout_risk: {_q(r.fanout_risk)}")
        if r.join_warning:
            lines.append(f"    join_warning: {_q(r.join_warning)}")

    lines.append("negative_guardrails:")
    if not model.negative_guardrails:
        lines.append("  []")
    for g in model.negative_guardrails:
        lines.append(f"  - code: {_q(g.code)}")
        lines.append(f"    domain: {_q(g.domain)}")
        lines.append(f"    reason: {_q(g.reason)}")

    return "\n".join(lines) + "\n"
