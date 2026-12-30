"""Zero-LLM Pre-Query Entity & Column-Value Linker (<15ms, RBAC & RLS Safe).

Bridges the gap between natural-language question phrases and exact database literals / wide-table columns
BEFORE LLM Turn 1:
1. Matches quoted phrases, capitalized multi-word spans, and high-signal keywords against `_dm_entity_index`
   (already isolated per-role and per-RLS).
2. Spotlights relevant columns on wide tables (>=20 columns) via CamelCase/snake_case lexical matching
   so smaller models do not overlook critical flags/columns buried in 50-80 column schemas.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb

from datamate.agent.tools.sandbox import create_ephemeral_rls_connection, readonly_duckdb_config
from datamate.core.text import fold_vietnamese

_STOPWORDS = {
    # English generic query words
    "what", "which", "where", "when", "whom", "whose", "that", "this", "these", "those",
    "with", "from", "into", "onto", "over", "under", "about", "above", "below", "between",
    "among", "through", "during", "before", "after", "have", "has", "had", "were", "been",
    "being", "does", "done", "doing", "will", "would", "could", "should", "than", "then",
    "them", "they", "their", "there", "here", "each", "every", "some", "many", "more",
    "most", "much", "only", "also", "just", "very", "such", "same", "other", "both",
    "number", "count", "total", "average", "highest", "lowest", "largest", "smallest",
    "list", "give", "show", "find", "tell", "please", "need", "want", "how", "are", "the",
    "and", "for", "not", "all", "any", "per", "its", "can", "you", "your", "our", "out",
    # Vietnamese generic query words
    "trong", "nhung", "nhieu", "nhat", "nhau", "duoc", "khong", "nhung", "bang", "theo",
    "cua", "cho", "voi", "cac", "nhung", "nao", "bao", "nhieu", "tong", "trung", "binh",
    "cao", "thap", "lon", "nho", "giam", "tang", "hay", "hoac", "nhung", "dang", "chua",
    "thang", "nam", "ngay", "tuan", "quy", "doanh", "thu", "don", "hang", "san", "pham",
    "tinh", "liet", "ke", "biet", "giup", "toi", "minh", "xem", "kiem", "tra",
}

_QUOTED_RE = re.compile(r'["\']([^"\']{2,48})["\']')
_CAP_SPAN_RE = re.compile(r"\b(?:[A-Z][a-zA-Z0-9&'-]*)(?:\s+(?:[A-Z0-9][a-zA-Z0-9&'-]*|of|and|the|in|for|to)){1,4}\b")
_CAMEL_SPLIT_RE = re.compile(r"([a-z0-9])([A-Z])")


def _safe_literal(val: str, max_len: int = 48) -> str:
    s = str(val).replace("\r", " ").replace("\n", " ").replace("`", "").replace("<", "").replace(">", "").strip()
    return s[:max_len]


def _extract_search_phrases(text: str) -> list[str]:
    """Extract high-signal quoted phrases, capitalized multi-word spans, and folded 2-grams/keywords."""
    phrases: list[str] = []
    seen: set[str] = set()

    def _add(raw: str) -> None:
        f = fold_vietnamese(raw)
        if not f or len(f) < 3 or f in seen:
            return
        toks = f.split()
        if all(t in _STOPWORDS or t.isdigit() for t in toks):
            return
        seen.add(f)
        phrases.append(f)

    # 1. Explicit quoted strings (highest signal)
    for m in _QUOTED_RE.finditer(text):
        _add(m.group(1))

    # 2. Capitalized multi-word spans (e.g. 'Youth Authority', 'Provision 2', 'Dark Ascension', 'San Bernardino')
    for m in _CAP_SPAN_RE.finditer(text):
        span = m.group(0).strip()
        _add(span)
        parts = span.split()
        if len(parts) > 2:
            for i in range(len(parts) - 1):
                _add(f"{parts[i]} {parts[i + 1]}")

    # 3. Folded content bigrams and informative unigrams (cap total queries for <10ms budget)
    words = [w for w in fold_vietnamese(text).split() if len(w) >= 2]
    for i in range(len(words) - 1):
        w1, w2 = words[i], words[i + 1]
        if w1 not in _STOPWORDS and (w2 not in _STOPWORDS or w2.isdigit()):
            _add(f"{w1} {w2}")
    for w in words:
        if len(w) >= 4 and w not in _STOPWORDS and not w.isdigit():
            _add(w)

    return phrases[:18]


def _tokenize_identifier(col_name: str) -> set[str]:
    spaced = _CAMEL_SPLIT_RE.sub(r"\1 \2", col_name)
    folded = fold_vietnamese(spaced)
    return {t for t in folded.split() if len(t) >= 3 and t not in _STOPWORDS}


def build_prequery_value_links(
    *,
    gold_duckdb_path: Path,
    question: str,
    evidence_hint: str = "",
    row_filters: dict[str, list[str]] | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
    max_value_lines: int = 8,
    max_col_lines: int = 6,
) -> str:
    """Lookup exact DB values in `_dm_entity_index` & spotlight relevant wide-table columns in <15ms."""
    combined_text = f"{question}\n{evidence_hint}".strip()
    if not combined_text:
        return ""
    phrases = _extract_search_phrases(combined_text)
    q_tokens = {w for w in fold_vietnamese(combined_text).split() if len(w) >= 3 and w not in _STOPWORDS}
    if not phrases and not q_tokens:
        return ""

    owns_con = connection is None
    if connection is not None:
        con = connection
    elif row_filters:
        con = create_ephemeral_rls_connection(gold_duckdb_path, row_filters=row_filters)
    else:
        con = duckdb.connect(str(gold_duckdb_path), read_only=True, config=readonly_duckdb_config())

    value_hits: dict[tuple[str, str], list[tuple[str, int, int]]] = {}
    col_spotlights: list[tuple[float, str]] = []

    try:
        tbls = {
            str(r[0])
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }

        # 1. Pre-query exact / substring lookup in _dm_entity_index
        if "_dm_entity_index" in tbls and phrases:
            # Prioritize multi-word phrases first, then distinctive single keywords
            multi_phrases = [p for p in phrases if " " in p][:8]
            single_phrases = [p for p in phrases if " " not in p and len(p) >= 5][:8]
            ordered = multi_phrases + single_phrases

            for ph in ordered:
                if len(value_hits) >= max_value_lines * 2:
                    break
                # Exact or token-contained match on folded_value
                if " " in ph:
                    sql = (
                        "SELECT table_name, column_name, raw_value, row_freq, "
                        "CASE WHEN folded_value = ? THEN 3 "
                        "     WHEN folded_value LIKE ? THEN 2 ELSE 1 END AS score "
                        "FROM _dm_entity_index "
                        "WHERE folded_value = ? OR folded_value LIKE ? "
                        "ORDER BY score DESC, row_freq DESC LIMIT 8"
                    )
                    pat = f"%{ph}%"
                    rows = con.execute(sql, [ph, f"{ph}%", ph, pat]).fetchall()
                else:
                    # For single words, require exact match or word-boundary substring to avoid noisy hits
                    sql = (
                        "SELECT table_name, column_name, raw_value, row_freq, "
                        "CASE WHEN folded_value = ? THEN 3 ELSE 1 END AS score "
                        "FROM _dm_entity_index "
                        "WHERE folded_value = ? "
                        "   OR (' ' || folded_value || ' ') LIKE ? "
                        "ORDER BY score DESC, row_freq DESC LIMIT 6"
                    )
                    rows = con.execute(sql, [ph, ph, f"% {ph} %"]).fetchall()

                for tname, cname, rval, freq, sc in rows:
                    key = (str(tname), str(cname))
                    lst = value_hits.setdefault(key, [])
                    sval = _safe_literal(str(rval))
                    if sval and all(x[0] != sval for x in lst):
                        lst.append((sval, int(freq or 0), int(sc) * (2 if " " in ph else 1)))

        # 2. Wide-table column relevance spotlight (>=20 columns in a table)
        if "_dm_table_catalog" in tbls and q_tokens:
            cat_rows = con.execute(
                "SELECT table_name, column_name, inferred_type, non_null_count, null_count, min_value, max_value "
                "FROM _dm_table_catalog WHERE NOT starts_with(table_name, '_dm_')"
            ).fetchall()
            by_tbl: dict[str, list[tuple[Any, ...]]] = {}
            for row in cat_rows:
                by_tbl.setdefault(str(row[0]), []).append(row)

            for tname, cols in by_tbl.items():
                if len(cols) < 20:
                    continue
                for _, cname, ctype, nn, nl, mn, mx in cols:
                    cname_s = str(cname)
                    c_toks = _tokenize_identifier(cname_s)
                    if not c_toks:
                        continue
                    overlap = c_toks & q_tokens
                    # Also check prefix stem match (e.g. 'text' matches 'textless', 'transl' matches 'translation')
                    stem_hits = 0
                    for ct in c_toks:
                        if any((ct.startswith(qt) or qt.startswith(ct)) and min(len(ct), len(qt)) >= 4 for qt in q_tokens):
                            stem_hits += 1
                    score = len(overlap) * 2.0 + stem_hits * 1.0
                    if score >= 1.0:
                        tot = int(nn or 0) + int(nl or 0)
                        null_note = f", null={int(round(int(nl or 0) * 100 / tot))}%" if (tot > 0 and int(nl or 0) / tot >= 0.05) else ""
                        rng = ""
                        if str(ctype).lower() in ("integer", "float") and mn is not None and mx is not None:
                            rng = f"[{mn}..{mx}]"
                        col_spotlights.append((score, f"{tname}.{cname_s}:{ctype}{rng}{null_note}"))
    except Exception:
        return ""
    finally:
        if owns_con:
            con.close()

    out_lines: list[str] = []
    if value_hits:
        # Sort columns by highest match score then total frequency
        ranked = sorted(
            value_hits.items(),
            key=lambda kv: (-max(x[2] for x in kv[1]), -sum(x[1] for x in kv[1])),
        )[:max_value_lines]
        out_lines.append("=== MATCHED DB VALUES (exact literals found in your DB) ===")
        for (tname, cname), vals in ranked:
            vals_sorted = sorted(vals, key=lambda x: (-x[2], -x[1]))[:5]
            formatted = ", ".join(f"{v!r} ({f})" for v, f, _ in vals_sorted)
            out_lines.append(f"- {tname}.{cname}: {formatted}")

    if col_spotlights:
        col_spotlights.sort(key=lambda x: -x[0])
        seen_c: set[str] = set()
        picked: list[str] = []
        for _, desc in col_spotlights:
            if desc not in seen_c:
                seen_c.add(desc)
                picked.append(desc)
            if len(picked) >= max_col_lines:
                break
        if picked:
            out_lines.append("=== RELEVANT WIDE-TABLE COLUMNS ===")
            out_lines.append("- " + "; ".join(picked))

    return "\n".join(out_lines)
