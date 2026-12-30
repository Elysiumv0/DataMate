"""Compact Gold Context Card builder for high-precision, low-token Context Engineering."""

from __future__ import annotations

from collections import OrderedDict
import json
from pathlib import Path
import threading
from typing import Any

import duckdb

from datamate.agent.tools.sandbox import readonly_duckdb_config

_CARD_CACHE_LOCK = threading.Lock()
_CARD_CACHE: OrderedDict[tuple[str, int, int, int], str] = OrderedDict()
_CARD_CACHE_MAXSIZE = 256


def clear_context_card_cache() -> None:
    with _CARD_CACHE_LOCK:
        _CARD_CACHE.clear()


def _discover_empirical_formulas(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    numeric_cols: list[str],
    *,
    max_formulas: int = 3,
) -> list[str]:
    """Empirically verify algebraic identities (C ~= A * B and C ~= A - B) on up to 500 sample rows.

    Industry-agnostic: tells the Agent ground-truth spreadsheet math (e.g. `thanh_tien ~= so_luong * gia_ban_le`,
    `con_no ~= tong_don - khach_tra`) directly from data without any column-name heuristics.
    """
    if len(numeric_cols) < 3 or len(numeric_cols) > 14:
        return []
    qt = '"' + table_name.replace('"', '""') + '"'
    cols_sql = ", ".join('"' + c.replace('"', '""') + '"' for c in numeric_cols)
    try:
        sample_rows = con.execute(f"SELECT {cols_sql} FROM {qt} LIMIT 500").fetchall()
    except Exception:
        return []
    if len(sample_rows) < 5:
        return []

    # Transpose to float columns
    n_cols = len(numeric_cols)
    col_vals: list[list[float | None]] = [[] for _ in range(n_cols)]
    for r in sample_rows:
        for i in range(n_cols):
            v = r[i]
            col_vals[i].append(float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None)

    # Identify columns with non-trivial variance (skip constant 0/1 columns)
    active = []
    col_medians: dict[int, float] = {}
    for i in range(n_cols):
        nz = [x for x in col_vals[i] if x is not None and abs(x) > 1e-9]
        if len(nz) >= 5 and len(set(nz)) >= 2:
            active.append(i)
            s_abs = sorted(abs(x) for x in nz)
            col_medians[i] = s_abs[len(s_abs) // 2]
    if len(active) < 3:
        return []

    found: list[tuple[float, str]] = []
    used_targets: set[int] = set()
    # 1) Multiplicative identities: C ≈ A * B
    for ci in active:
        target_vals = col_vals[ci]
        best_match: tuple[float, str] | None = None
        for idx_a, ai in enumerate(active):
            if ai == ci:
                continue
            for bi in active[idx_a + 1 :]:
                if bi == ci:
                    continue
                valid = 0
                matched = 0
                non_unit_prod = 0
                for a_v, b_v, c_v in zip(col_vals[ai], col_vals[bi], target_vals):
                    if a_v is None or b_v is None or c_v is None:
                        continue
                    if abs(a_v) < 1e-9 or abs(b_v) < 1e-9 or abs(c_v) < 1e-9:
                        continue
                    valid += 1
                    if abs(a_v - 1.0) > 1e-6 and abs(b_v - 1.0) > 1e-6:
                        non_unit_prod += 1
                    prod = a_v * b_v
                    if abs(prod - c_v) <= max(1.0, 0.02 * abs(c_v)):
                        matched += 1
                if valid >= 5 and non_unit_prod >= 2:
                    ratio = matched / valid
                    if ratio >= 0.85 and (best_match is None or ratio > best_match[0]):
                        best_match = (
                            ratio,
                            f"{numeric_cols[ci]} ≈ {numeric_cols[ai]} * {numeric_cols[bi]} ({int(round(ratio * 100))}% rows)",
                        )
        if best_match is not None and ci not in used_targets:
            used_targets.add(ci)
            found.append(best_match)

    # 2) Additive difference identities: C ≈ A - B (e.g. con_no ≈ tong_don - khach_tra)
    seen_additive_triples: set[frozenset[int]] = set()
    for ai in active:
        for bi in active:
            if bi == ai:
                continue
            for ci in active:
                if ci in (ai, bi):
                    continue
                triple = frozenset((ai, bi, ci))
                if triple in seen_additive_triples:
                    continue
                # Canonical direction: A has >= median magnitude of B and C (so A is the gross/total)
                if col_medians[ai] < col_medians[bi] or col_medians[ai] < col_medians[ci]:
                    continue
                valid = 0
                matched = 0
                nontrivial = 0
                for a_v, b_v, c_v in zip(col_vals[ai], col_vals[bi], col_vals[ci]):
                    if a_v is None or b_v is None or c_v is None:
                        continue
                    if abs(a_v) < 1e-9:
                        continue
                    valid += 1
                    if abs(b_v) > 1e-9 and abs(c_v) > 1e-9:
                        nontrivial += 1
                    if abs((a_v - b_v) - c_v) <= max(1.0, 0.01 * max(abs(a_v), abs(c_v))):
                        matched += 1
                if valid >= 10 and nontrivial >= 5:
                    ratio = matched / valid
                    if ratio >= 0.90:
                        seen_additive_triples.add(triple)
                        # Prefer expressing the smaller residual as C ≈ A - B
                        if col_medians[ci] <= col_medians[bi]:
                            expr = f"{numeric_cols[ci]} ≈ {numeric_cols[ai]} - {numeric_cols[bi]} ({int(round(ratio * 100))}% rows)"
                        else:
                            expr = f"{numeric_cols[bi]} ≈ {numeric_cols[ai]} - {numeric_cols[ci]} ({int(round(ratio * 100))}% rows)"
                        found.append((ratio - 0.001, expr))

    found.sort(key=lambda x: -x[0])
    return [f for _, f in found[:max_formulas]]


def discover_dominant_outlier_values(
    con: duckdb.DuckDBPyConnection,
    *,
    min_table_rows: int = 50,
    min_distinct: int = 25,
    min_share: float = 0.03,
    min_uniform_lift: float = 6.0,
    min_ratio_to_rank10: float = 5.0,
) -> dict[tuple[str, str], list[dict[str, object]]]:
    """Statistically detect super-head default/placeholder clusters (0% wordlists, 0% regex).

    Handles BOTH single-value spikes AND multi-synonym default clusters (e.g. 'khách lẻ', 'Khách lẻ',
    'kl', 'lẻ', 'WALKIN', 'N/A') by comparing each top-8 value against the column's uniform expectation
    (row_count / distinct_count) AND the rank-10 entity frequency.
    """
    outliers: dict[tuple[str, str], list[dict[str, object]]] = {}
    try:
        rows = con.execute(
            """
            WITH ranked AS (
                SELECT
                    e.table_name,
                    e.column_name,
                    e.raw_value,
                    e.row_freq,
                    c.distinct_count,
                    t.row_count,
                    ROW_NUMBER() OVER (PARTITION BY e.table_name, e.column_name ORDER BY e.row_freq DESC) AS rn
                FROM _dm_entity_index e
                JOIN _dm_table_catalog c
                  ON e.table_name = c.table_name AND e.column_name = c.column_name
                JOIN _dm_semantic_tables t
                  ON e.table_name = t.table_name
                WHERE c.distinct_count >= ? AND t.row_count >= ?
            )
            SELECT table_name, column_name, raw_value, row_freq, distinct_count, row_count, rn
            FROM ranked
            WHERE rn <= 10
            ORDER BY table_name, column_name, rn
            """,
            [min_distinct, min_table_rows],
        ).fetchall()
    except Exception:
        return outliers

    grouped: dict[tuple[str, str], list[tuple[str, int, int, int]]] = {}
    for tname, cname, rval, freq, dcnt, rcnt, _rn in rows:
        grouped.setdefault((str(tname), str(cname)), []).append(
            (str(rval), int(freq or 0), int(dcnt or 1), int(rcnt or 1))
        )

    for (tname, cname), top_k in grouped.items():
        if len(top_k) < 3:
            continue
        baseline_freq = top_k[-1][1]  # rank-10 (or lowest available rank) frequency
        hits: list[dict[str, object]] = []
        for val, freq, dcnt, rcnt in top_k[:8]:
            share = freq / max(1, rcnt)
            uniform_exp = rcnt / max(1, dcnt)
            lift = freq / max(1.0, uniform_exp)
            ratio_ref = freq / max(1, baseline_freq)
            if share >= min_share and lift >= min_uniform_lift and ratio_ref >= min_ratio_to_rank10:
                hits.append(
                    {
                        "value": val,
                        "freq": freq,
                        "share": round(share, 3),
                        "lift": round(lift, 1),
                    }
                )
        if hits:
            outliers[(tname, cname)] = hits
    return outliers


def _discover_empirical_joins(
    con: duckdb.DuckDBPyConnection,
    tables: list[tuple],
    cols_by_tbl: dict[str, list[tuple]],
    existing_rels: list[tuple],
    *,
    max_new_joins: int = 8,
) -> list[tuple[str, str, str, str, str, bool, int]]:
    """Discover cross-table joins purely from string value containment when column names differ.

    Zero column-name regex: samples up to 250 distinct non-null string values per candidate column
    and detects empirical containment >= 40% across different tables along with join cardinality.
    """
    existing_pairs = {
        (str(ft).lower(), str(fc).lower(), str(tt).lower(), str(tc).lower())
        for ft, fc, tt, tc, *_ in existing_rels
    }
    existing_pairs |= {(tt, tc, ft, fc) for ft, fc, tt, tc in existing_pairs}

    row_counts = {str(r[0]): int(r[3] or 0) for r in tables}
    # Select up to 24 high-signal string candidate columns across tables
    candidates: list[tuple[str, str, int, int]] = []
    for t_row in tables:
        tname = str(t_row[0])
        rcnt = row_counts.get(tname, 0)
        if rcnt < 5:
            continue
        for _, cname, _orig, ctype, dcnt, _mn, _mx, *_rest in cols_by_tbl.get(tname, []):
            if cname.startswith("_dm_") or str(ctype or "").lower() != "string":
                continue
            di = int(dcnt or 0)
            if di >= 5:
                candidates.append((tname, str(cname), di, rcnt))
    # Prioritize columns with higher cardinality (likely IDs/keys/entity references)
    candidates.sort(key=lambda x: -x[2])
    candidates = candidates[:24]

    samples: dict[tuple[str, str], set[str]] = {}
    for tname, cname, _di, _rcnt in candidates:
        qt = '"' + tname.replace('"', '""') + '"'
        qc = '"' + cname.replace('"', '""') + '"'
        try:
            vals = [
                str(r[0]).strip()
                for r in con.execute(
                    f"SELECT DISTINCT CAST({qc} AS VARCHAR) FROM {qt} WHERE {qc} IS NOT NULL LIMIT 250"
                ).fetchall()
                if r[0] is not None and 2 <= len(str(r[0]).strip()) <= 48
            ]
            # Filter out tiny numeric strings (e.g. '1', '2', '10') that could collide accidentally
            non_trivial = {v for v in vals if not (v.isdigit() and len(v) <= 3)}
            if len(non_trivial) >= 5:
                samples[(tname, cname)] = non_trivial
        except Exception:
            continue

    cand_meta = {(t, c): (di, rc) for t, c, di, rc in candidates}
    keys = list(samples.keys())
    found: list[tuple[float, tuple[str, str, str, str, str, bool, int]]] = []
    for i, (t1, c1) in enumerate(keys):
        s1 = samples[(t1, c1)]
        for t2, c2 in keys[i + 1 :]:
            if t1 == t2:
                continue
            if (t1.lower(), c1.lower(), t2.lower(), c2.lower()) in existing_pairs:
                continue
            s2 = samples[(t2, c2)]
            overlap = len(s1 & s2)
            if overlap < 5:
                continue
            denom = min(len(s1), len(s2))
            containment = overlap / max(1, denom)
            if containment < 0.40:
                continue
            d1, r1 = cand_meta[(t1, c1)]
            d2, r2 = cand_meta[(t2, c2)]
            u1 = (r1 / max(1, d1)) <= 1.05
            u2 = (r2 / max(1, d2)) <= 1.05
            # Orient FK (many/smaller) -> PK (unique/target); skip low-cardinality N:M enum collisions (e.g. unit columns)
            if u2 and not u1:
                ft, fc, tt, tc, card, fanout = t1, c1, t2, c2, "N:1", False
            elif u1 and not u2:
                ft, fc, tt, tc, card, fanout = t2, c2, t1, c1, "N:1", False
            elif u1 and u2:
                ft, fc, tt, tc, card, fanout = t1, c1, t2, c2, "1:1", False
            elif d1 >= 25 and d2 >= 25:
                ft, fc, tt, tc, card, fanout = t1, c1, t2, c2, "N:M", True
            else:
                continue
            found.append((containment, (ft, fc, tt, tc, card, fanout, int(round(containment * 100)))))

    found.sort(key=lambda x: -x[0])
    return [item for _, item in found[:max_new_joins]]


def _is_safe_enum_preview_token(raw_val: str, *, max_len: int = 36) -> bool:
    """Structural token hygiene: only inline short atomic enum literals in System Prompt (no markup/control chars)."""
    s = raw_val.strip()
    if not s or len(s) > max_len:
        return False
    if any(ord(ch) < 32 for ch in s):
        return False
    if any(tok in s for tok in ("<", ">", "```", '"""')):
        return False
    return True


def _format_compact_num(raw: Any) -> str | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    try:
        fv = float(s)
        if fv != fv:
            return None
        if abs(fv - round(fv)) < 1e-9 and abs(fv) < 1e12:
            return str(int(round(fv)))
        return f"{fv:.4g}"
    except ValueError:
        return None


def build_compact_context_card(gold_duckdb_path: Path, *, max_chars: int = 16000) -> str:
    """Build a dense, token-efficient schema + enum + measure-scope + relationship + guardrail card from Gold DuckDB.

    Results are cached in a thread-safe LRU keyed by (resolved_path, mtime_ns, size, max_chars):
    since every WAP role DB file is immutable and isolated per (workspace, snapshot, role),
    this guarantees zero cross-role leakage and zero stale reads while cutting DuckDB metadata I/O under load.
    """
    resolved = gold_duckdb_path.resolve()
    try:
        st = resolved.stat()
        cache_key = (str(resolved), st.st_mtime_ns, st.st_size, max_chars)
    except OSError:
        cache_key = None

    if cache_key is not None:
        with _CARD_CACHE_LOCK:
            cached = _CARD_CACHE.get(cache_key)
            if cached is not None:
                _CARD_CACHE.move_to_end(cache_key)
                return cached

    con = duckdb.connect(str(gold_duckdb_path), read_only=True, config=readonly_duckdb_config())
    try:
        st_cols = {r[1] for r in con.execute("PRAGMA table_info('_dm_semantic_tables')").fetchall()}
        has_scope_cols = {"order_level_columns", "line_level_columns"}.issubset(st_cols)
        if has_scope_cols:
            tables = con.execute(
                "SELECT table_name, table_role, grain, row_count, primary_key_candidates, "
                "exact_duplicate_rows, duplicate_policy, date_coverage_min, date_coverage_max, "
                "order_key_column, order_level_columns, line_level_columns "
                "FROM _dm_semantic_tables ORDER BY row_count DESC"
            ).fetchall()
        else:
            tables = [
                (*row, None, "[]", "[]")
                for row in con.execute(
                    "SELECT table_name, table_role, grain, row_count, primary_key_candidates, "
                    "exact_duplicate_rows, duplicate_policy, date_coverage_min, date_coverage_max "
                    "FROM _dm_semantic_tables ORDER BY row_count DESC"
                ).fetchall()
            ]

        cols_by_tbl: dict[str, list[tuple]] = {}
        for r in con.execute(
            "SELECT table_name, column_name, original_column_name, inferred_type, distinct_count, "
            "min_value, max_value, non_null_count, null_count "
            "FROM _dm_table_catalog"
        ).fetchall():
            cols_by_tbl.setdefault(r[0], []).append(r)

        # Fetch low-cardinality enum values (distinct <= 15) + top-3 sample literals for medium-cardinality strings
        enums_by_col: dict[tuple[str, str], list[str]] = {}
        samples_by_col: dict[tuple[str, str], list[str]] = {}
        for tname, cname, raw_val, _freq, dcnt in con.execute(
            """
            SELECT e.table_name, e.column_name, e.raw_value, e.row_freq, c.distinct_count
            FROM _dm_entity_index e
            JOIN _dm_table_catalog c
              ON e.table_name = c.table_name AND e.column_name = c.column_name
            WHERE c.distinct_count BETWEEN 1 AND 500
            ORDER BY e.table_name, e.column_name, e.row_freq DESC
            """
        ).fetchall():
            sv = str(raw_val)
            if not _is_safe_enum_preview_token(sv, max_len=36):
                continue
            key = (tname, cname)
            if int(dcnt or 0) <= 15:
                lst = enums_by_col.setdefault(key, [])
                if len(lst) < 10:
                    lst.append(sv)
            else:
                slst = samples_by_col.setdefault(key, [])
                if len(slst) < 3:
                    slst.append(sv)

        rels = con.execute(
            "SELECT from_table, from_column, to_table, to_column, cardinality, fanout_risk "
            "FROM _dm_semantic_relationships"
        ).fetchall()
        empirical_joins = _discover_empirical_joins(con, tables, cols_by_tbl, rels)
        outlier_defaults = discover_dominant_outlier_values(con)

        guards = con.execute("SELECT code, reason FROM _dm_negative_guardrails").fetchall()

        # Empirical algebraic formula discovery (C ~= A * B and C ~= A - B) per table on the active role DB
        formulas_by_tbl: dict[str, list[str]] = {}
        for tname_row in tables:
            tname_f = tname_row[0]
            num_cols = [
                cname
                for _, cname, _orig, ctype, _dcnt, _mn, _mx, *_rest in cols_by_tbl.get(tname_f, [])
                if not cname.startswith("_dm_") and str(ctype or "").lower() in ("integer", "float")
            ]
            if len(num_cols) >= 3:
                f_list = _discover_empirical_formulas(con, tname_f, num_cols)
                if f_list:
                    formulas_by_tbl[tname_f] = f_list
    finally:
        con.close()

    lines: list[str] = ["### GOLD TABLES (DuckDB read-only)"]
    for (
        tname,
        role,
        grain,
        rcnt,
        pk_json,
        dups,
        dup_pol,
        dmin,
        dmax,
        okey_col,
        per_order_json,
        per_line_json,
    ) in tables:
        pk_str = pk_json if pk_json and pk_json != "[]" else "none"
        date_str = f" | dates={dmin}..{dmax}" if dmin else ""
        dedup_str = f" | DEDUP_VIEW=_dm_dedup_{tname} ({dups} exact dups)" if (dups and dup_pol == "dedup_within_order") else ""
        # Detect empirical multi-row-per-order key purely from schema cardinality (no question regex)
        grain_note = ""
        if rcnt and rcnt >= 20:
            for _, cname, _orig, _ctype, dcnt, _mn, _mx, *_rest in cols_by_tbl.get(tname, []):
                if dcnt and dcnt >= 5:
                    ratio = rcnt / dcnt
                    if 1.15 <= ratio <= 25.0 and (
                        cname.startswith(("ma_don", "ma_hd", "ma_hoa_don", "so_hd", "so_don", "ma_gd", "order_id"))
                        or cname in ("ma_phieu", "so_phieu")
                    ):
                        grain_note = (
                            f" | GRAIN_KEY={cname} (~{ratio:.1f} rows/{cname}; "
                            f"count orders with COUNT(DISTINCT {cname}), NOT COUNT(*))"
                        )
                        break
        lines.append(f"- **{tname}** ({role}, rows={rcnt}, pk={pk_str}{date_str}{dedup_str}{grain_note}) — {grain}")
        per_order_cols = json.loads(per_order_json) if per_order_json else []
        per_line_cols = json.loads(per_line_json) if per_line_json else []
        if per_order_cols or per_line_cols:
            scope_parts: list[str] = []
            if per_order_cols:
                key_hint = okey_col or "order_id"
                scope_parts.append(
                    f"PER_ORDER (repeated on every line — DO NOT SUM directly; dedup by {key_hint} first): {per_order_cols}"
                )
            if per_line_cols:
                scope_parts.append(f"PER_LINE (safe to SUM directly): {per_line_cols}")
            lines.append("  measure_scope: " + " | ".join(scope_parts))
        if formulas_by_tbl.get(tname):
            lines.append("  verified_formulas: " + " | ".join(formulas_by_tbl[tname]))
        col_parts: list[str] = []
        for _, cname, orig, ctype, dcnt, mn_val, mx_val, nn_cnt, nl_cnt in cols_by_tbl.get(tname, []):
            if cname.startswith("_dm_"):
                continue
            vals = enums_by_col.get((tname, cname))
            samples = samples_by_col.get((tname, cname))
            outlier = outlier_defaults.get((tname, cname))
            ctype_l = str(ctype or "").lower()
            orig_hint = f"({orig})" if orig and orig.lower() != cname.lower() else ""
            tot_c = int(nn_cnt or 0) + int(nl_cnt or 0)
            null_pct = int(round(int(nl_cnt or 0) * 100.0 / tot_c)) if tot_c > 0 else 0
            null_tag = f"null={null_pct}%" if null_pct >= 10 else ""

            if vals:
                enum_s = ", ".join(repr(v) for v in vals[:8])
                zp_sample = next(
                    (
                        v.strip()
                        for v in ([str(mn_val).strip()] if mn_val is not None else []) + list(vals[:8])
                        if len(v.strip()) >= 2
                        and v.strip().startswith("0")
                        and v.strip().isdigit()
                        and _is_safe_enum_preview_token(v.strip(), max_len=24)
                    ),
                    None,
                )
                extra_tags: list[str] = []
                if ctype_l == "string" and zp_sample is not None:
                    extra_tags.append(f"zero_padded len={len(zp_sample)}")
                if null_tag:
                    extra_tags.append(null_tag)
                et = f"; {'; '.join(extra_tags)}" if extra_tags else ""
                col_parts.append(f"{cname}{orig_hint}:{ctype}[{enum_s}{et}]")
            elif ctype_l in ("float", "integer"):
                f_mn = _format_compact_num(mn_val)
                f_mx = _format_compact_num(mx_val)
                parts_h = [p for p in (f"{f_mn}..{f_mx}" if (f_mn is not None and f_mx is not None) else "", null_tag) if p]
                rng_hint = f"[{'; '.join(parts_h)}]" if parts_h else ""
                col_parts.append(f"{cname}{orig_hint}:{ctype}{rng_hint}")
            elif ctype_l in ("date", "datetime"):
                s_mn = str(mn_val)[:10] if mn_val else ""
                s_mx = str(mx_val)[:10] if mx_val else ""
                parts_h = [p for p in (f"{s_mn}..{s_mx}" if (s_mn and s_mx) else "", null_tag) if p]
                rng_hint = f"[{'; '.join(parts_h)}]" if parts_h else ""
                col_parts.append(f"{cname}{orig_hint}:{ctype}{rng_hint}")
            else:
                hints: list[str] = []
                mn_s = str(mn_val).strip() if mn_val is not None else ""
                mx_s = str(mx_val).strip() if mx_val is not None else ""
                # Detect zero-padded digit codes empirically (e.g. '01100170109835', '0756')
                if len(mn_s) >= 2 and mn_s.startswith("0") and mn_s.isdigit() and _is_safe_enum_preview_token(mn_s, max_len=24):
                    hints.append(f"zero_padded len={len(mn_s)} e.g. {mn_s!r}")
                elif outlier:
                    vals_s = ", ".join(repr(o["value"]) for o in outlier[:4])
                    tot_pct = int(round(sum(float(o["share"]) for o in outlier) * 100))
                    hints.append(f"SUPER_HEAD_DEFAULT=[{vals_s}] ({tot_pct}%)")
                elif samples:
                    hints.append("e.g. " + ", ".join(repr(v) for v in samples[:3]))
                elif mn_s and mx_s and _is_safe_enum_preview_token(mn_s, max_len=24) and _is_safe_enum_preview_token(mx_s, max_len=24):
                    hints.append(f"e.g. {mn_s!r}..{mx_s!r}")
                if null_tag:
                    hints.append(null_tag)
                h_str = f"[{'; '.join(hints)}]" if hints else ""
                col_parts.append(f"{cname}{orig_hint}:{ctype}{h_str}")
        lines.append("  cols: " + "; ".join(col_parts))

    if rels or empirical_joins:
        lines.append("\n### JOINS")
        for ft, fc, tt, tc, card, fanout in rels[:20]:
            warn = " [FANOUT_RISK]" if fanout else ""
            lines.append(f"- {ft}.{fc} -> {tt}.{tc} ({card}{warn})")
        for ft, fc, tt, tc, card, fanout, pct in empirical_joins:
            warn = " [FANOUT_RISK]" if fanout else ""
            lines.append(f"- {ft}.{fc} -> {tt}.{tc} ({card}{warn}, empirical overlap {pct}%)")

    if guards:
        lines.append("\n### MISSING DATA GUARDRAILS (return status='missing_data' if question requires these)")
        for code, reason in guards:
            lines.append(f"- {code}: {reason}")

    text = "\n".join(lines)[:max_chars]
    if cache_key is not None:
        with _CARD_CACHE_LOCK:
            _CARD_CACHE[cache_key] = text
            _CARD_CACHE.move_to_end(cache_key)
            while len(_CARD_CACHE) > _CARD_CACHE_MAXSIZE:
                _CARD_CACHE.popitem(last=False)
    return text


def compact_business_rules(
    rulebook_text: str,
    *,
    active_roles: set[str] | None = None,
    max_chars: int | None = 2200,
) -> str:
    """Prune irrelevant industry sections and keep compact high-signal business rules."""
    if not rulebook_text:
        return ""
    # Strip formatting/scoring section (§9) since AgentResponse contract governs output
    cut_idx = rulebook_text.find("## 9.")
    trimmed = rulebook_text[:cut_idx] if cut_idx != -1 else rulebook_text

    # Remove markdown table borders to save ~25% tokens
    cleaned_lines: list[str] = []
    for line in trimmed.splitlines():
        s = line.strip()
        if not s or s.startswith("|---"):
            continue
        if s.startswith("|") and s.endswith("|"):
            parts = [p.strip() for p in s.strip("|").split("|")]
            cleaned_lines.append("- " + ": ".join(parts))
        else:
            cleaned_lines.append(s)
    cleaned = "\n".join(cleaned_lines)
    return cleaned[:max_chars] if max_chars is not None else cleaned
