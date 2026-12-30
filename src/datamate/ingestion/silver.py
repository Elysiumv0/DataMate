"""Silver tier transformation: schema-aware coalescing, safe forward-fill, typing, quarantine, and Parquet output."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from datamate.core.contracts.data import ColumnProfile, RowConservation, SilverTableArtifact
from datamate.ingestion.parsers import (
    extract_split_stem,
    is_blank_row,
    is_null_like,
    is_subtotal_row,
    normalize_nfc,
    parse_messy_bool,
    parse_messy_date,
    parse_number_with_unit,
    slugify_identifier,
)
from datamate.ingestion.readers import RawTablePart
from datamate.infra.storage.object_store import ObjectStore

# Columns that must stay strings (codes, document/invoice numbers, phone numbers, tax IDs, IDs, lots)
# Note: keep standalone `no` out so Vietnamese debt columns (`con_no`, `no_cuoi_ky`) remain numeric.
_FORCE_STRING_COL_RE = re.compile(
    r"(^|_)(ma|id|code|sku|sdt|dien_thoai|so_dien_thoai|phone|cccd|cmnd|mst|ma_so_thue|tax_code|"
    r"barcode|ma_vach|so_hoa_don|so_hd|so_ct|so_phieu|so_don|ma_lo|so_lo|stt_lo|email|url|hinh_anh|"
    r"zip_code|postal_code|(?:invoice|order|receipt|bill|doc|voucher|ref|serial|lot|batch)_no)(_|$)",
    re.IGNORECASE,
)

# Order/document ID columns eligible as group anchor for safe forward-fill
_ANCHOR_ID_COL_RE = re.compile(
    r"^(ma_don|ma_don_hang|ma_hoa_don|ma_hd|ma_bill|so_hoa_don|so_hd|order_id|ma_phieu|so_phieu|ma_nhap_hang)$",
    re.IGNORECASE,
)

_MONEY_OR_QTY_COL_RE = re.compile(
    r"(gia|tien|thu|chi|no|no_|du|ton|sl|so_luong|tri_gia|thanh_tien|chiet_khau|giam_gia|phi|thue|vat|von|lai|doanh_thu|tong)",
    re.IGNORECASE,
)

_DOT_THOUSANDS_SIGNAL_RE = re.compile(r"^[+-]?\d{1,3}(?:\.\d{3})+(?:\s*(?:vnđ|vnd|đ))?$", re.IGNORECASE)
_CURRENCY_DOT_SIGNAL_RE = re.compile(r"\.\d{3}\s*(?:vnđ|vnd|đ)$", re.IGNORECASE)


@dataclass
class _LogicalTableGroup:
    table_name: str
    parts: list[RawTablePart]
    coalesced: bool


def _schema_jaccard(cols_a: list[str], cols_b: list[str]) -> float:
    sa, sb = set(cols_a), set(cols_b)
    if not sa or not sb:
        return 0.0
    return len(sa & sb) / len(sa | sb)


def coalesce_raw_parts(parts: list[RawTablePart]) -> list[_LogicalTableGroup]:
    """Group multi-sheet monthly workbooks & split files (_1/_2/_2026) when schemas align.

    Multi-entity workbooks (different schemas per sheet) remain separate logical tables.
    """
    if not parts:
        return []

    # Step 1: Group SQLite tables directly (never coalesce across distinct SQLite tables)
    sqlite_groups: list[_LogicalTableGroup] = []
    file_parts: list[RawTablePart] = []
    for p in parts:
        if p.source_kind == "sqlite":
            sqlite_groups.append(
                _LogicalTableGroup(
                    table_name=slugify_identifier(p.source_sheet_or_table, fallback="table"),
                    parts=[p],
                    coalesced=False,
                )
            )
        else:
            file_parts.append(p)

    # Step 2: Cluster file/sheet parts by normalized file stem + compatible schema
    by_stem: dict[str, list[RawTablePart]] = defaultdict(list)
    for p in file_parts:
        stem, _ = extract_split_stem(p.source_file)
        by_stem[stem].append(p)

    groups: list[_LogicalTableGroup] = list(sqlite_groups)
    used_names: dict[str, int] = Counter(g.table_name for g in groups)

    def _unique_name(base: str) -> str:
        cnt = used_names[base] + 1
        used_names[base] = cnt
        return base if cnt == 1 else f"{base}_{cnt}"

    for stem, stem_parts in sorted(by_stem.items()):
        # Cluster parts inside this stem by schema compatibility (Jaccard >= 0.80)
        clusters: list[list[RawTablePart]] = []
        for p in stem_parts:
            placed = False
            for cl in clusters:
                if _schema_jaccard(cl[0].headers_clean, p.headers_clean) >= 0.80:
                    cl.append(p)
                    placed = True
                    break
            if not placed:
                clusters.append([p])

        if len(clusters) == 1:
            cl = clusters[0]
            # Single schema across all sheets/parts of this file stem -> coalesce under stem name
            groups.append(
                _LogicalTableGroup(
                    table_name=_unique_name(stem),
                    parts=cl,
                    coalesced=len(cl) > 1,
                )
            )
        else:
            # Multi-entity workbook (e.g., DuLieuBanHang.xlsx with DanhSachHoaDon, DanhSachSanPham...)
            for cl in clusters:
                if len(cl) == 1:
                    sheet_slug = slugify_identifier(cl[0].source_sheet_or_table, fallback=stem)
                    tname = stem if sheet_slug in ("sheet1", "sheet_1", "data", "trang_tinh1") else sheet_slug
                    groups.append(
                        _LogicalTableGroup(
                            table_name=_unique_name(tname),
                            parts=cl,
                            coalesced=False,
                        )
                    )
                else:
                    # Multiple sheets matched inside a multi-entity workbook
                    groups.append(
                        _LogicalTableGroup(
                            table_name=_unique_name(stem),
                            parts=cl,
                            coalesced=True,
                        )
                    )
    return groups


def _safe_forward_fill(
    col_names: list[str],
    rows: list[list[Any]],
    part_boundaries: list[tuple[str, str]],
) -> dict[str, int]:
    """Forward-fill grouped order rows safely (Rulebook §8) without touching sparse columns."""
    ffill_counts: dict[str, int] = {c: 0 for c in col_names}
    if len(rows) < 2:
        return ffill_counts

    # Find anchor column (order/document ID)
    anchor_idx: int | None = None
    for idx, cname in enumerate(col_names):
        if _ANCHOR_ID_COL_RE.match(cname):
            anchor_idx = idx
            break
    if anchor_idx is None:
        return ffill_counts

    # Verify grouped-row pattern: first row populated, 2%..90% continuation blanks
    non_null_anchor = [not is_null_like(r[anchor_idx]) for r in rows]
    if not non_null_anchor[0]:
        return ffill_counts
    blank_count = sum(1 for x in non_null_anchor if not x)
    blank_ratio = blank_count / len(rows)
    if not (0.01 <= blank_ratio <= 0.90):
        return ffill_counts

    # Empirically detect which OTHER columns are order-level (populated on anchor rows, blank on continuation rows)
    eligible_cols: list[int] = [anchor_idx]
    for c_idx in range(len(col_names)):
        if c_idx == anchor_idx:
            continue
        on_anchor_total = 0
        on_anchor_filled = 0
        on_cont_total = 0
        on_cont_blank = 0
        for r_idx, r in enumerate(rows):
            filled = not is_null_like(r[c_idx])
            if non_null_anchor[r_idx]:
                on_anchor_total += 1
                if filled:
                    on_anchor_filled += 1
            else:
                on_cont_total += 1
                if not filled:
                    on_cont_blank += 1
        if on_anchor_total > 0 and on_cont_total > 0:
            anchor_fill_rate = on_anchor_filled / on_anchor_total
            cont_blank_rate = on_cont_blank / on_cont_total
            # Must be genuinely order-level: mostly present on anchor rows AND almost always blank on continuation rows
            if anchor_fill_rate >= 0.65 and cont_blank_rate >= 0.85:
                eligible_cols.append(c_idx)

    # Execute forward-fill strictly within the same (source_file, source_sheet) boundary
    last_values: dict[int, Any] = {}
    last_boundary: tuple[str, str] | None = None
    for r_idx, r in enumerate(rows):
        b = part_boundaries[r_idx]
        if b != last_boundary:
            last_values.clear()
            last_boundary = b

        if not is_null_like(r[anchor_idx]):
            # New group anchor row -> capture order-level values
            for c_idx in eligible_cols:
                last_values[c_idx] = r[c_idx]
        else:
            # Continuation row -> only fill if we have a valid anchor in current sheet
            if anchor_idx in last_values and not is_null_like(last_values[anchor_idx]):
                for c_idx in eligible_cols:
                    if is_null_like(r[c_idx]) and c_idx in last_values and not is_null_like(last_values[c_idx]):
                        r[c_idx] = last_values[c_idx]
                        ffill_counts[col_names[c_idx]] += 1

    return ffill_counts


_DATE_HINT_COL_RE = re.compile(r"(^|_)(ngay|date|thoi_gian|han_tra|han_su_dung|han_dung|hsd|tao_luc|ngay_sinh)(_|$)", re.IGNORECASE)


def _infer_column_spec(
    col_name: str,
    values: list[Any],
    row_years: list[int | None],
) -> dict[str, Any]:
    """Infer target Silver type, dot-thousands convention, and companion unit presence."""
    non_null_indices = [i for i, v in enumerate(values) if not is_null_like(v)]
    if not non_null_indices:
        return {"type": "string", "dot_as_thousands": False, "has_unit": False, "is_empty": True}

    if _FORCE_STRING_COL_RE.search(col_name):
        return {"type": "string", "dot_as_thousands": False, "has_unit": False, "is_empty": False}

    # Stratified sample up to 2000 non-null cells
    step = max(1, len(non_null_indices) // 2000)
    sample_idx = non_null_indices[::step][:2000]
    n_sample = len(sample_idx)

    # 1. Check Date / Timestamp (enable Excel serial dates & modal year fallback when full dates exist)
    strict_date_hits = 0
    has_time = False
    year_counts: Counter[int] = Counter()
    for i in sample_idx:
        parsed, t_flag, ok = parse_messy_date(values[i], default_year=row_years[i], allow_excel_serial=False)
        if ok and parsed is not None:
            strict_date_hits += 1
            year_counts[parsed.year] += 1
            if t_flag:
                has_time = True
    sample_modal_year = year_counts.most_common(1)[0][0] if year_counts else None
    allow_serial = bool(_DATE_HINT_COL_RE.search(col_name)) or (strict_date_hits > 0)
    allow_epoch = bool(_DATE_HINT_COL_RE.search(col_name))
    if (allow_serial or allow_epoch or sample_modal_year is not None) and strict_date_hits < n_sample:
        date_ok = 0
        for i in sample_idx:
            parsed, t_flag, ok = parse_messy_date(
                values[i],
                default_year=(row_years[i] or sample_modal_year),
                allow_excel_serial=allow_serial,
                allow_unix_epoch=allow_epoch,
            )
            if ok and parsed is not None:
                date_ok += 1
                if t_flag:
                    has_time = True
    else:
        date_ok = strict_date_hits
    if date_ok / n_sample >= 0.85:
        return {
            "type": "timestamp" if has_time else "date",
            "dot_as_thousands": False,
            "has_unit": False,
            "is_empty": False,
            "allow_unix_epoch": allow_epoch,
        }

    # 2. Check Boolean (strict: >=98% pure boolean tokens so categorical status/attendance codes stay string)
    bool_ok = sum(1 for i in sample_idx if parse_messy_bool(values[i])[1])
    if bool_ok / n_sample >= 0.98:
        return {"type": "boolean", "dot_as_thousands": False, "has_unit": False, "is_empty": False}

    # 3. Detect Vietnamese dot-as-thousands convention (e.g., "53.500đ", "1.500.000", "25.000")
    dot_signals = 0
    str_samples = [normalize_nfc(values[i]) for i in sample_idx if isinstance(values[i], str)]
    for s in str_samples:
        if _CURRENCY_DOT_SIGNAL_RE.search(s) or (s.count(".") >= 2 and _DOT_THOUSANDS_SIGNAL_RE.match(s)):
            dot_signals += 1
    dot_as_thousands = dot_signals > 0
    if not dot_as_thousands and _MONEY_OR_QTY_COL_RE.search(col_name):
        # If column name is money/price and strings look like "35.000" (3 digits after dot) with no 1-2 digit decimals
        three_dig = sum(1 for s in str_samples if re.fullmatch(r"[+-]?\d{1,3}\.\d{3}", s))
        other_dec = sum(1 for s in str_samples if re.fullmatch(r"[+-]?\d+\.\d{1,2}", s))
        if three_dig >= 3 and other_dec == 0:
            dot_as_thousands = True

    # 4. Check Numeric (integer / float) + optional attached unit ("3 chai")
    num_ok = 0
    has_float = False
    unit_hits = 0
    for i in sample_idx:
        num, unit, ok = parse_number_with_unit(values[i], dot_as_thousands=dot_as_thousands)
        if ok and num is not None:
            num_ok += 1
            if isinstance(num, float):
                has_float = True
            if unit is not None:
                unit_hits += 1
    if num_ok / n_sample >= 0.85:
        return {
            "type": "float" if has_float else "integer",
            "dot_as_thousands": dot_as_thousands,
            "has_unit": unit_hits > 0,
            "is_empty": False,
        }

    return {"type": "string", "dot_as_thousands": False, "has_unit": False, "is_empty": False}


def _arrow_array_for_type(col_type: str, values: list[Any]) -> pa.Array:
    if col_type == "integer":
        return pa.array(values, type=pa.int64())
    if col_type == "float":
        return pa.array([float(v) if v is not None else None for v in values], type=pa.float64())
    if col_type == "boolean":
        return pa.array(values, type=pa.bool_())
    if col_type == "date":
        return pa.array(
            [v.date() if isinstance(v, dt.datetime) else v for v in values],
            type=pa.date32(),
        )
    if col_type == "timestamp":
        coerced = [
            dt.datetime(v.year, v.month, v.day) if (isinstance(v, dt.date) and not isinstance(v, dt.datetime)) else v
            for v in values
        ]
        return pa.array(coerced, type=pa.timestamp("us"))
    return pa.array([str(v) if v is not None else None for v in values], type=pa.string())


def _is_repeated_header_row(
    raw_row: list[Any], headers_clean: list[str], headers_raw: list[str]
) -> bool:
    """Detect paginated export repeated header rows structurally (zero domain hardcoding)."""
    non_empty = 0
    matched = 0
    for idx, val in enumerate(raw_row):
        if idx >= len(headers_clean) or is_null_like(val):
            continue
        if not isinstance(val, str):
            continue
        non_empty += 1
        slug = slugify_identifier(val, fallback="")
        if slug and (slug == headers_clean[idx] or normalize_nfc(val).lower() == headers_raw[idx].lower()):
            matched += 1
    return non_empty >= 3 and (matched / non_empty) >= 0.70


def transform_group_to_silver(
    *,
    group: _LogicalTableGroup,
    workspace_id: str,
    snapshot_id: str,
    object_store: ObjectStore,
) -> SilverTableArtifact:
    """Clean, coalesce, forward-fill, type-cast, quarantine bad rows, and write Silver Parquet."""
    # Align union schema across all parts in the group
    col_order: list[str] = []
    col_orig_map: dict[str, str] = {}
    for p in group.parts:
        for clean, orig in zip(p.headers_clean, p.headers_raw):
            if clean not in col_orig_map:
                col_order.append(clean)
                col_orig_map[clean] = orig

    bronze_raw_rows = sum(p.bronze_raw_rows for p in group.parts)
    header_and_preamble_rows = sum(p.header_and_preamble_rows for p in group.parts)
    blank_rows_dropped = 0
    subtotal_rows_dropped = 0

    aligned_rows: list[list[Any]] = []
    row_years: list[int | None] = []
    row_boundaries: list[tuple[str, str]] = []
    source_files_seen: list[str] = []
    source_sheets_seen: list[str] = []

    for p in group.parts:
        if p.source_file not in source_files_seen:
            source_files_seen.append(p.source_file)
        sheet_label = f"{p.source_file}::{p.source_sheet_or_table}"
        if sheet_label not in source_sheets_seen:
            source_sheets_seen.append(sheet_label)
        idx_map = {cname: i for i, cname in enumerate(p.headers_clean)}

        for raw_r in p.rows:
            if is_blank_row(raw_r):
                blank_rows_dropped += 1
                continue
            if _is_repeated_header_row(raw_r, p.headers_clean, p.headers_raw):
                header_and_preamble_rows += 1
                continue
            if is_subtotal_row(raw_r):
                subtotal_rows_dropped += 1
                continue
            aligned = [
                raw_r[idx_map[c]] if (c in idx_map and idx_map[c] < len(raw_r)) else None
                for c in col_order
            ]
            aligned_rows.append(aligned)
            row_years.append(p.default_year)
            row_boundaries.append((p.source_file, p.source_sheet_or_table))

    # Safe grouped-row forward-fill (only when anchor order-ID pattern holds)
    ffill_counts = _safe_forward_fill(col_order, aligned_rows, row_boundaries)

    # Infer column types
    n_rows = len(aligned_rows)
    col_specs: dict[str, dict[str, Any]] = {}
    for c_idx, cname in enumerate(col_order):
        col_vals = [aligned_rows[r_idx][c_idx] for r_idx in range(n_rows)]
        col_specs[cname] = _infer_column_spec(cname, col_vals, row_years)

    # Parse every column; if full-table error rate >= 15%, degrade column safely to string
    parsed_columns: dict[str, list[Any]] = {}
    extracted_unit_cols: dict[str, list[str | None]] = {}
    parse_errors_by_col: dict[str, int] = {}
    row_error_reasons: list[list[str]] = [[] for _ in range(n_rows)]

    for c_idx, cname in enumerate(col_order):
        spec = col_specs[cname]
        ctype = spec["type"]
        dot_k = spec["dot_as_thousands"]
        col_out: list[Any] = []
        unit_out: list[str | None] = []
        err_indices: list[int] = []
        non_null_total = 0

        if ctype in ("integer", "float"):
            saw_float = ctype == "float"
            for r_idx in range(n_rows):
                val = aligned_rows[r_idx][c_idx]
                if not is_null_like(val):
                    non_null_total += 1
                num, unit, ok = parse_number_with_unit(val, dot_as_thousands=dot_k)
                if not ok:
                    err_indices.append(r_idx)
                    col_out.append(None)
                    unit_out.append(None)
                else:
                    if isinstance(num, float):
                        saw_float = True
                    col_out.append(num)
                    unit_out.append(unit)
            # Stabilize: if >=15% non-null fail parse across full table, degrade to string cleanly
            if non_null_total > 0 and (len(err_indices) / non_null_total) >= 0.15:
                spec["type"] = "string"
                spec["has_unit"] = False
                col_out = [
                    normalize_nfc(str(aligned_rows[r_idx][c_idx]))
                    if not is_null_like(aligned_rows[r_idx][c_idx])
                    else None
                    for r_idx in range(n_rows)
                ]
                err_indices = []
            else:
                spec["type"] = "float" if saw_float else "integer"
                if spec["has_unit"] and any(u is not None for u in unit_out):
                    extracted_unit_cols[f"{cname}__unit"] = unit_out

        elif ctype in ("date", "timestamp"):
            saw_time = ctype == "timestamp"
            allow_epoch = bool(spec.get("allow_unix_epoch", False))
            # Empirical modal year fallback for partial DD/MM cells when sheet/file name lacks a year
            modal_year_counts: Counter[int] = Counter()
            for r_idx in range(min(n_rows, 500)):
                v0 = aligned_rows[r_idx][c_idx]
                p0, _, ok0 = parse_messy_date(
                    v0, default_year=None, allow_excel_serial=True, allow_unix_epoch=allow_epoch
                )
                if ok0 and p0 is not None:
                    modal_year_counts[p0.year] += 1
            col_fallback_year = modal_year_counts.most_common(1)[0][0] if modal_year_counts else None

            for r_idx in range(n_rows):
                val = aligned_rows[r_idx][c_idx]
                if not is_null_like(val):
                    non_null_total += 1
                parsed, t_flag, ok = parse_messy_date(
                    val,
                    default_year=(row_years[r_idx] or col_fallback_year),
                    allow_excel_serial=True,
                    allow_unix_epoch=allow_epoch,
                )
                if not ok:
                    err_indices.append(r_idx)
                    col_out.append(None)
                else:
                    if t_flag:
                        saw_time = True
                    col_out.append(parsed)
            if non_null_total > 0 and (len(err_indices) / non_null_total) >= 0.15:
                spec["type"] = "string"
                col_out = [
                    normalize_nfc(str(aligned_rows[r_idx][c_idx]))
                    if not is_null_like(aligned_rows[r_idx][c_idx])
                    else None
                    for r_idx in range(n_rows)
                ]
                err_indices = []
            else:
                spec["type"] = "timestamp" if saw_time else "date"

        elif ctype == "boolean":
            for r_idx in range(n_rows):
                val = aligned_rows[r_idx][c_idx]
                if not is_null_like(val):
                    non_null_total += 1
                b_val, ok = parse_messy_bool(val)
                if not ok:
                    err_indices.append(r_idx)
                    col_out.append(None)
                else:
                    col_out.append(b_val)
            if non_null_total > 0 and (len(err_indices) / non_null_total) >= 0.15:
                spec["type"] = "string"
                col_out = [
                    normalize_nfc(str(aligned_rows[r_idx][c_idx]))
                    if not is_null_like(aligned_rows[r_idx][c_idx])
                    else None
                    for r_idx in range(n_rows)
                ]
                err_indices = []
        else:
            for r_idx in range(n_rows):
                val = aligned_rows[r_idx][c_idx]
                col_out.append(normalize_nfc(str(val)) if not is_null_like(val) else None)

        parsed_columns[cname] = col_out
        parse_errors_by_col[cname] = len(err_indices)
        for r_idx in err_indices:
            row_error_reasons[r_idx].append(f"{cname}:invalid_{spec['type']}")

    # Partition into valid Silver rows vs Quarantine dead-letter rows
    valid_indices: list[int] = []
    quarantine_indices: list[int] = []
    for r_idx in range(n_rows):
        if row_error_reasons[r_idx]:
            quarantine_indices.append(r_idx)
        else:
            valid_indices.append(r_idx)

    # Build final Silver PyArrow table (including lineage metadata columns)
    final_col_names: list[str] = []
    arrow_arrays: list[pa.Array] = []
    col_profiles: list[ColumnProfile] = []
    date_mins: list[str] = []
    date_maxs: list[str] = []

    for cname in col_order:
        ctype = col_specs[cname]["type"]
        valid_vals = [parsed_columns[cname][i] for i in valid_indices]
        final_col_names.append(cname)
        arrow_arrays.append(_arrow_array_for_type(ctype, valid_vals))

        # Compute ColumnProfile (no PII/high-cardinality strings emitted as categories)
        non_null_vals = [v for v in valid_vals if v is not None]
        nn = len(non_null_vals)
        nl = len(valid_vals) - nn
        distinct_set = set(non_null_vals)
        d_cnt = len(distinct_set)
        min_v: str | None = None
        max_v: str | None = None
        if nn > 0 and ctype in ("integer", "float"):
            lo, hi = min(non_null_vals), max(non_null_vals)
            min_v, max_v = str(lo), str(hi)
        elif nn > 0 and ctype in ("date", "timestamp"):
            iso_vals = [
                v.isoformat() if isinstance(v, (dt.date, dt.datetime)) else str(v)
                for v in non_null_vals
            ]
            min_v, max_v = min(iso_vals), max(iso_vals)
            date_mins.append(min_v[:10])
            date_maxs.append(max_v[:10])
        top_cats: list[str] = []
        if ctype == "string" and 1 <= d_cnt <= 25:
            top_cats = [k for k, _ in Counter(non_null_vals).most_common(15)]

        parse_errs = parse_errors_by_col.get(cname, 0)
        denom = nn + parse_errs
        col_profiles.append(
            ColumnProfile(
                name=cname,
                original_name=col_orig_map[cname],
                inferred_type=ctype,
                non_null_count=nn,
                null_count=nl,
                null_ratio=round(nl / max(1, len(valid_vals)), 4),
                distinct_count=d_cnt,
                parse_error_count=parse_errs,
                parse_error_ratio=round(parse_errs / max(1, denom), 4),
                min_value=min_v,
                max_value=max_v,
                top_categories=top_cats,
                forward_filled_cells=ffill_counts.get(cname, 0),
                is_empty_column=(nn == 0),
            )
        )

        # Attach companion extracted unit column if generated
        unit_col_name = f"{cname}__unit"
        if unit_col_name in extracted_unit_cols:
            u_vals = [extracted_unit_cols[unit_col_name][i] for i in valid_indices]
            final_col_names.append(unit_col_name)
            arrow_arrays.append(pa.array(u_vals, type=pa.string()))
            u_nn = sum(1 for u in u_vals if u is not None)
            u_dist = set(u for u in u_vals if u is not None)
            col_profiles.append(
                ColumnProfile(
                    name=unit_col_name,
                    original_name=f"{col_orig_map[cname]} (extracted unit)",
                    inferred_type="string",
                    non_null_count=u_nn,
                    null_count=len(u_vals) - u_nn,
                    null_ratio=round((len(u_vals) - u_nn) / max(1, len(u_vals)), 4),
                    distinct_count=len(u_dist),
                    top_categories=sorted(u_dist)[:15],
                )
            )

    # Lineage columns on every Silver row
    final_col_names.extend(["_dm_source_file", "_dm_source_sheet"])
    arrow_arrays.append(pa.array([row_boundaries[i][0] for i in valid_indices], type=pa.string()))
    arrow_arrays.append(pa.array([row_boundaries[i][1] for i in valid_indices], type=pa.string()))

    silver_pa = pa.table(dict(zip(final_col_names, arrow_arrays)))
    silver_key = f"workspaces/{workspace_id}/silver/{snapshot_id}/{group.table_name}.parquet"
    buf = pa.BufferOutputStream()
    pq.write_table(silver_pa, buf, compression="snappy")
    object_store.put_bytes(silver_key, buf.getvalue().to_pybytes())

    # Write Quarantine Parquet if any bad rows were captured
    quarantine_key: str | None = None
    if quarantine_indices:
        q_cols: dict[str, list[str | None]] = {c: [] for c in col_order}
        q_cols["_dm_source_file"] = []
        q_cols["_dm_source_sheet"] = []
        q_cols["_dm_quarantine_reason"] = []
        for r_idx in quarantine_indices:
            for c_idx, cname in enumerate(col_order):
                v = aligned_rows[r_idx][c_idx]
                q_cols[cname].append(None if v is None else str(v))
            q_cols["_dm_source_file"].append(row_boundaries[r_idx][0])
            q_cols["_dm_source_sheet"].append(row_boundaries[r_idx][1])
            q_cols["_dm_quarantine_reason"].append("; ".join(row_error_reasons[r_idx]))
        q_table = pa.table({k: pa.array(v, type=pa.string()) for k, v in q_cols.items()})
        quarantine_key = f"workspaces/{workspace_id}/quarantine/{snapshot_id}/{group.table_name}.parquet"
        qbuf = pa.BufferOutputStream()
        pq.write_table(q_table, qbuf, compression="snappy")
        object_store.put_bytes(quarantine_key, qbuf.getvalue().to_pybytes())

    # Row conservation check
    accounted = (
        header_and_preamble_rows
        + blank_rows_dropped
        + subtotal_rows_dropped
        + len(quarantine_indices)
        + len(valid_indices)
    )
    conservation = RowConservation(
        bronze_raw_rows=bronze_raw_rows,
        header_and_preamble_rows=header_and_preamble_rows,
        blank_rows_dropped=blank_rows_dropped,
        subtotal_rows_dropped=subtotal_rows_dropped,
        quarantined_rows=len(quarantine_indices),
        silver_valid_rows=len(valid_indices),
        conserved=(accounted == bronze_raw_rows),
    )

    schema_sig = json.dumps(
        [(cp.name, cp.inferred_type) for cp in col_profiles], ensure_ascii=False
    )
    schema_hash = hashlib.sha256(schema_sig.encode("utf-8")).hexdigest()[:16]

    return SilverTableArtifact(
        table_name=group.table_name,
        source_files=source_files_seen,
        source_sheets_or_tables=source_sheets_seen,
        coalesced_from_parts=group.coalesced,
        parquet_object_key=silver_key,
        quarantine_object_key=quarantine_key,
        row_count=len(valid_indices),
        quarantine_count=len(quarantine_indices),
        column_count=len(col_profiles),
        schema_hash=schema_hash,
        columns=col_profiles,
        row_conservation=conservation,
        date_coverage_min=min(date_mins) if date_mins else None,
        date_coverage_max=max(date_maxs) if date_maxs else None,
    )
