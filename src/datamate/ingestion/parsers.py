"""Deterministic Vietnamese & spreadsheet normalization utilities for messy SME data."""

from __future__ import annotations

import datetime as dt
import math
import re
import unicodedata
from decimal import Decimal
from typing import Any

_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_WHITESPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_YEAR_RE = re.compile(r"(?<!\d)(20[1-3]\d)(?!\d)")
_SPLIT_SUFFIX_RE = re.compile(
    r"^(.+?)(?:[_\-\s.]+(?:20[1-3]\d[-_.]?\d{2}[-_.]?\d{2}[_\-\s.]+20[1-3]\d[-_.]?\d{2}[-_.]?\d{2}|20[1-3]\d[-_.]?\d{2}[-_.]?\d{2}|20[1-3]\d[-_.]\d{2}|(?:part\s*)?(?:\d{1,2}|20[1-3]\d)))$",
    re.IGNORECASE,
)

_NULL_TOKENS = {"", "-", "--", "—", "n/a", "na", "null", "none", "nan", "#n/a", "#value!", "#ref!"}

_SUBTOTAL_LABEL_RE = re.compile(
    r"^\s*(tổng\s*cộng|tong\s*cong|tổng\s*tháng|tong\s*thang|tổng\s*quý|tong\s*quy|tổng\s*năm|tong\s*nam|"
    r"tổng\s*tiền|tổng\s*số|tổng\b|tong\b|cộng\b|cong\b|grand\s*total|sub\s*total|subtotal|total)\s*:?\s*$",
    re.IGNORECASE,
)
_SUBTOTAL_PREFIX_RE = re.compile(
    r"^\s*(?:tổng\s*cộng|tong\s*cong|cộng\s*(?:ngày|ngay|tuần|tuan|tháng|thang|quý|quy|năm|nam)|"
    r"cong\s*(?:ngay|tuan|thang|quy|nam)|tổng\s*(?:ngày|ngay|tuần|tuan|tháng|thang|quý|quy|năm|nam)|"
    r"grand\s*total|sub\s*total|subtotal)\b",
    re.IGNORECASE,
)
_FOOTNOTE_LABEL_RE = re.compile(r"^\s*(ghi\s*chú|ghi\s*chu|lưu\s*ý|luu\s*y|note)\s*:", re.IGNORECASE)

# Date regexes (ISO / RFC3339 with optional fractional seconds & TZ offset, DD/MM/YYYY, DD/MM, T<m>/<d>, VN text date)
_WEEKDAY_PREFIX_RE = re.compile(
    r"^(?:(?:thứ|thu)\s*(?:hai|ba|tư|tu|năm|nam|sáu|sau|bảy|bay|[2-7])|chủ\s*nhật|chu\s*nhat|cn|"
    r"monday|tuesday|wednesday|thursday|friday|saturday|sunday|mon|tue|wed|thu|fri|sat|sun)\s*[,\-:]\s*",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(
    r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[T\s](\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?)?$"
)
_DMY_DATE_RE = re.compile(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{2,4})(?:\s+(\d{1,2}):(\d{2})(?::(\d{2}))?)?$")
_DM_ONLY_RE = re.compile(r"^(\d{1,2})[-/.](\d{1,2})$")
_TM_DAY_RE = re.compile(r"^[tT](\d{1,2})[-/.](\d{1,2})$")
_VN_TEXT_DATE_RE = re.compile(
    r"^(?:ngày|ngay)?\s*(\d{1,2})\s*(?:thg|tháng|thang)\s*(\d{1,2})(?:[,\s]+(?:năm|nam)?\s*(\d{2,4}))?$",
    re.IGNORECASE,
)

# Numeric regexes (comma/dot/ISO-SI space thousands, IEEE scientific notation, Vietnamese currency shorthands)
_COMMA_THOUSANDS_RE = re.compile(r"^[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?$")
_DOT_THOUSANDS_RE = re.compile(r"^[+-]?\d{1,3}(?:\.\d{3})+(?:,\d+)?$")
_SPACE_THOUSANDS_RE = re.compile(r"^[+-]?\d{1,3}(?:[ \u00a0]\d{3})+(?:[.,]\d+)?$")
_SCIENTIFIC_NUM_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?[eE][+-]?\d+$")
_PLAIN_NUM_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")
_COMMA_DEC_RE = re.compile(r"^[+-]?\d+,\d{1,2}$")
_CURRENCY_SUFFIX_RE = re.compile(r"(?:\s*(?:vnđ|vnd|đồng|dong|đ)\s*)$", re.IGNORECASE)
_NUM_WITH_UNIT_RE = re.compile(
    r"^([+-]?\d+(?:[.,]\d+)?)\s+([^\d\s/\\:;,.()\-+][^\n\r/\\:;,.()]{0,24})$"
)
_NUM_TIGHT_UNIT_RE = re.compile(r"^([+-]?\d+(?:[.,]\d+)?)([a-zA-Z]{1,6})$")
_TR_INFIX_RE = re.compile(r"^([+-]?\d+)\s*(?:tr|triệu|trieu)\s*(\d{1,6})?$", re.IGNORECASE)
_TR_DECIMAL_RE = re.compile(r"^([+-]?\d+(?:[.,]\d+)?)\s*(?:tr|triệu|trieu)$", re.IGNORECASE)
_K_INFIX_RE = re.compile(r"^([+-]?\d+)\s*k\s*(\d{1,3})?$", re.IGNORECASE)
_K_DECIMAL_RE = re.compile(r"^([+-]?\d+(?:[.,]\d+)?)\s*k$", re.IGNORECASE)
_UNIT_EXCLUDE_TOKENS = {"k", "tr", "triệu", "trieu", "nghin", "nghìn", "vnđ", "vnd", "đồng", "dong", "đ"}

# Strict boolean literals only (single-letter 'x' is a categorical attendance/matrix mark, NOT boolean)
_BOOL_TRUE = {"true", "yes", "có", "co", "✓"}
_BOOL_FALSE = {"false", "no", "không", "khong"}


def normalize_nfc(value: str) -> str:
    """Normalize Vietnamese text to NFC, strip zero-width artifacts, and normalize spaces."""
    if value.isascii():
        if "  " not in value and "\t" not in value and "\n" not in value and "\r" not in value:
            return value.strip()
        return _WHITESPACE_RE.sub(" ", value).strip()
    s = unicodedata.normalize("NFC", value)
    if "\u200b" in s or "\u200c" in s or "\u200d" in s or "\ufeff" in s:
        s = _ZERO_WIDTH_RE.sub("", s)
    if "\u00a0" in s:
        s = s.replace("\u00a0", " ")
    if "  " in s or "\t" in s or "\n" in s or "\r" in s:
        s = _WHITESPACE_RE.sub(" ", s)
    return s.strip()


def fold_vietnamese(value: str) -> str:
    """Accent-folded, lowercase, space-collapsed string for fuzzy/accentless search."""
    s = normalize_nfc(value)
    s = s.replace("đ", "d").replace("Đ", "D")
    s = unicodedata.normalize("NFD", s)
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.lower()
    return _NON_ALNUM_RE.sub(" ", s).strip()


def slugify_identifier(name: str, fallback: str = "col") -> str:
    """Convert any Vietnamese/CamelCase/messy header into a safe, deterministic ASCII snake_case identifier."""
    s = normalize_nfc(name)
    s = s.replace("đ", "d").replace("Đ", "D")
    s = unicodedata.normalize("NFD", s)
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    # Split CamelCase boundaries (e.g. SoBanHang -> So_Ban_Hang, MaHoaDon -> Ma_Hoa_Don, HDDT -> HDDT)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = s.lower()
    slug = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    if not slug:
        slug = fallback
    if slug and slug[0].isdigit():
        slug = f"c_{slug}"
    return slug[:64]


def deduplicate_column_names(raw_headers: list[str]) -> tuple[list[str], list[str]]:
    """Return (clean_sql_names, original_nfc_names) with deterministic collision resolution."""
    originals: list[str] = []
    cleaned: list[str] = []
    seen: dict[str, int] = {}
    for idx, h in enumerate(raw_headers):
        orig = normalize_nfc(str(h)) if h not in (None, "") else f"unnamed_{idx + 1}"
        base = slugify_identifier(orig, fallback=f"col_{idx + 1}")
        count = seen.get(base, 0) + 1
        seen[base] = count
        final = base if count == 1 else f"{base}_{count}"
        originals.append(orig)
        cleaned.append(final)
    return cleaned, originals


def extract_year_from_label(label: str) -> int | None:
    """Extract a plausible business year (2010..2039) from a sheet or file name."""
    m = _YEAR_RE.search(label)
    if m:
        return int(m.group(1))
    return None


def extract_split_stem(filename: str) -> tuple[str, bool]:
    """Return (normalized_stem, has_part_suffix) for grouping files like Orders_1.xlsx, Orders_2.xlsx."""
    base = filename.rsplit(".", 1)[0]
    m = _SPLIT_SUFFIX_RE.match(base)
    if m:
        return slugify_identifier(m.group(1), fallback="table"), True
    return slugify_identifier(base, fallback="table"), False


def is_null_like(value: Any) -> bool:
    if value is None:
        return True
    t = type(value)
    if t is str:
        if not value:
            return True
        if len(value) > 12:
            return False
        return value.strip().lower() in _NULL_TOKENS
    if t is int:
        return False
    if t is float:
        return math.isnan(value) or math.isinf(value)
    if isinstance(value, str):
        return normalize_nfc(value).lower() in _NULL_TOKENS
    if isinstance(value, float):
        return math.isnan(value) or math.isinf(value)
    return False


def is_blank_row(row: list[Any]) -> bool:
    return all(is_null_like(v) for v in row)


def is_subtotal_row(row: list[Any]) -> bool:
    """Detect trailing/interleaved subtotal ('Tổng cộng', 'Cộng ngày ...', 'Total') or footnote rows."""
    non_empty = [(idx, v) for idx, v in enumerate(row) if not is_null_like(v)]
    if not non_empty:
        return False
    has_blank_cells = len(non_empty) < len(row)
    # Inspect up to the first 2 non-empty text cells (do not let leading numeric columns mask the label)
    text_checked = 0
    for _, val in non_empty:
        if isinstance(val, str):
            norm = normalize_nfc(val)
            if not norm or _PLAIN_NUM_RE.match(norm) or _DOT_THOUSANDS_RE.match(norm) or _COMMA_THOUSANDS_RE.match(norm):
                continue
            text_checked += 1
            if _SUBTOTAL_LABEL_RE.match(norm):
                return True
            if has_blank_cells and _SUBTOTAL_PREFIX_RE.match(norm):
                return True
            if len(non_empty) <= 2 and _FOOTNOTE_LABEL_RE.match(norm):
                return True
            if text_checked >= 2:
                break
    return False


def _looks_like_data_token(val: Any) -> bool:
    if isinstance(val, (int, float, Decimal, dt.date, dt.datetime)) and not isinstance(val, bool):
        return True
    if isinstance(val, str):
        s = normalize_nfc(val)
        if _ISO_DATE_RE.match(s) or _DMY_DATE_RE.match(s):
            return True
        if _COMMA_THOUSANDS_RE.match(s) or _DOT_THOUSANDS_RE.match(s) or _PLAIN_NUM_RE.match(s):
            return True
    return False


def _count_monotonic_int_axis(cells: list[Any]) -> int:
    """Count cells forming a monotonic integer axis header (e.g. days 1..31, months 1..12, years 2020..2026)."""
    ints: list[int] = []
    for c in cells:
        if isinstance(c, bool):
            continue
        if isinstance(c, int):
            ints.append(c)
        elif isinstance(c, float) and c.is_integer():
            ints.append(int(c))
        elif isinstance(c, str):
            s = normalize_nfc(c)
            if re.fullmatch(r"\d{1,4}", s):
                ints.append(int(s))
    if len(ints) < 4:
        return 0
    # Find longest strictly increasing step-1 run (e.g. 1,2,3..31 or 2022,2023,2024,2025)
    best = 1
    cur = 1
    for i in range(1, len(ints)):
        if ints[i] == ints[i - 1] + 1:
            cur += 1
            if cur > best:
                best = cur
        else:
            cur = 1
    return best if best >= 4 else 0


def detect_header_row(rows: list[list[Any]], max_scan: int = 25) -> int:
    """Find the true header row index, skipping title banners/logos/blank lines and handling matrix headers."""
    if not rows:
        return 0
    limit = min(len(rows), max_scan)
    widths = [sum(1 for c in r if not is_null_like(c)) for r in rows[:limit]]
    max_width = max(widths) if widths else 0
    if max_width == 0:
        return 0

    best_idx = 0
    best_score = -1e9
    for idx in range(limit):
        row = rows[idx]
        non_empty = [c for c in row if not is_null_like(c)]
        width = len(non_empty)
        if width < max(2, int(max_width * 0.5)):
            continue
        norm_all = [normalize_nfc(str(c)) for c in non_empty]
        distinct_ratio = len(set(norm_all)) / max(1, width)
        axis_run = _count_monotonic_int_axis(non_empty)
        data_like = sum(1 for c in non_empty if _looks_like_data_token(c))
        # Sequential integer axis labels (1..31, 1..12, 2022..2026) alongside text headers are column headers, not data
        effective_data_like = max(0, data_like - axis_run) if (axis_run >= 4 and (width - data_like) >= 2) else data_like
        text_ratio = (width - effective_data_like) / max(1, width)
        width_ratio = width / max(1, max_width)
        # Penalize rows with embedded date objects/values when not a pure date axis
        has_date_cell = any(
            isinstance(c, (dt.date, dt.datetime))
            or (isinstance(c, str) and (_ISO_DATE_RE.match(normalize_nfc(c)) or _DMY_DATE_RE.match(normalize_nfc(c))))
            for c in non_empty
        )
        date_penalty = 2.0 if (has_date_cell and width >= 4 and axis_run < 4) else 0.0
        # Prefer rows with mostly header labels, 100% distinct cell names, full width, earlier in file
        score = (
            width_ratio * 4.0
            + text_ratio * 5.0
            + distinct_ratio * 3.5
            - date_penalty
            - idx * 0.08
        )
        # Bonus if next non-blank row looks like actual data (or lower distinctness like matrix marks)
        for nxt in rows[idx + 1 : min(len(rows), idx + 5)]:
            if not is_blank_row(nxt):
                nxt_non_empty = [c for c in nxt if not is_null_like(c)]
                if nxt_non_empty:
                    nxt_data_ratio = sum(1 for c in nxt_non_empty if _looks_like_data_token(c)) / len(nxt_non_empty)
                    nxt_distinct = len(set(normalize_nfc(str(c)) for c in nxt_non_empty)) / len(nxt_non_empty)
                    score += nxt_data_ratio * 1.5 + max(0.0, distinct_ratio - nxt_distinct) * 1.5
                break
        if score > best_score:
            best_score = score
            best_idx = idx
    return best_idx


def parse_messy_number(
    value: Any, *, dot_as_thousands: bool = False
) -> tuple[int | float | None, bool]:
    """Parse messy Vietnamese numeric values. Returns (parsed_value, ok).

    Null-like inputs return (None, True). Unparseable garbage returns (None, False).
    """
    if is_null_like(value):
        return None, True
    if isinstance(value, bool):
        return None, False
    if isinstance(value, int):
        return value, True
    if isinstance(value, float):
        if value.is_integer():
            return int(value), True
        return value, True
    if isinstance(value, Decimal):
        f = float(value)
        return (int(f) if f.is_integer() else f), True
    if not isinstance(value, str):
        return None, False

    s = normalize_nfc(value)
    neg = False
    if s.startswith("(") and s.endswith(")"):
        neg = True
        s = s[1:-1].strip()
    s = _CURRENCY_SUFFIX_RE.sub("", s).strip()
    if s.endswith("%"):
        return None, False  # keep percent strings explicit unless column is numeric

    # Handle Vietnamese shorthand: '2tr900' -> 2900000, '1tr' -> 1000000, '1,0584tr' -> 1058400
    m_tr_in = _TR_INFIX_RE.match(s)
    if m_tr_in:
        sign_neg = neg or m_tr_in.group(1).startswith("-")
        whole = abs(int(m_tr_in.group(1)))
        frac_str = m_tr_in.group(2)
        frac = int(frac_str.ljust(6, "0")) if frac_str else 0
        val_i = whole * 1_000_000 + frac
        return (-val_i if sign_neg else val_i), True

    m_tr_dec = _TR_DECIMAL_RE.match(s)
    if m_tr_dec:
        num = float(m_tr_dec.group(1).replace(",", ".")) * 1_000_000.0
        if neg:
            num = -num
        rounded = round(num, 4)
        return (int(rounded) if rounded.is_integer() else rounded), True

    # Handle Vietnamese 'k' shorthand: '39k' -> 39000, '35k5' -> 35500, '12.5k' -> 12500
    m_k_in = _K_INFIX_RE.match(s)
    if m_k_in:
        sign_neg = neg or m_k_in.group(1).startswith("-")
        whole = abs(int(m_k_in.group(1)))
        frac_str = m_k_in.group(2)
        frac = int(frac_str.ljust(3, "0")) if frac_str else 0
        val_i = whole * 1_000 + frac
        return (-val_i if sign_neg else val_i), True

    m_k_dec = _K_DECIMAL_RE.match(s)
    if m_k_dec:
        num = float(m_k_dec.group(1).replace(",", ".")) * 1000.0
        if neg:
            num = -num
        rounded = round(num, 4)
        return (int(rounded) if rounded.is_integer() else rounded), True

    # ISO / SI space-grouped thousands: "17 500 000", "120 000", "1 500 000,5"
    if _SPACE_THOUSANDS_RE.match(s):
        cleaned = s.replace("\u00a0", "").replace(" ", "").replace(",", ".")
        num = float(cleaned)
        if neg:
            num = -num
        return (int(num) if num.is_integer() else num), True

    # IEEE 754 scientific notation: "2.25E+07", "1E+06"
    if _SCIENTIFIC_NUM_RE.match(s):
        num = float(s)
        if neg:
            num = -num
        return (int(num) if num.is_integer() else num), True

    # Comma thousands: "35,000" or "1,250,000.50"
    if _COMMA_THOUSANDS_RE.match(s):
        cleaned = s.replace(",", "")
        num = float(cleaned)
        if neg:
            num = -num
        return (int(num) if num.is_integer() else num), True

    # Dot thousands: "1.500.000" or "35.000" (when dot_as_thousands or >=2 dots)
    if _DOT_THOUSANDS_RE.match(s) and (dot_as_thousands or s.count(".") >= 2 or "," in s):
        cleaned = s.replace(".", "").replace(",", ".")
        num = float(cleaned)
        if neg:
            num = -num
        return (int(num) if num.is_integer() else num), True

    # Plain number: "12345" or "-45.67"
    if _PLAIN_NUM_RE.match(s):
        if "." in s:
            num = float(s)
            if neg:
                num = -num
            return (int(num) if num.is_integer() else num), True
        num_i = int(s)
        return (-num_i if neg else num_i), True

    # European/Vietnamese decimal comma: "12,5"
    if _COMMA_DEC_RE.match(s):
        num = float(s.replace(",", "."))
        if neg:
            num = -num
        return (int(num) if num.is_integer() else num), True

    return None, False


def parse_number_with_unit(
    value: Any, *, dot_as_thousands: bool = False
) -> tuple[int | float | None, str | None, bool]:
    """Parse numeric value that may carry an attached unit like '3 chai' or '2.5 kg'.

    Returns (parsed_number, extracted_unit_or_none, ok).
    """
    num, ok = parse_messy_number(value, dot_as_thousands=dot_as_thousands)
    if ok:
        return num, None, True
    if isinstance(value, str):
        s = normalize_nfc(value)
        m = _NUM_WITH_UNIT_RE.match(s) or _NUM_TIGHT_UNIT_RE.match(s)
        if m:
            unit = m.group(2).strip()
            if unit.lower() not in _UNIT_EXCLUDE_TOKENS:
                n_val, n_ok = parse_messy_number(m.group(1), dot_as_thousands=dot_as_thousands)
                if n_ok and n_val is not None:
                    return n_val, unit, True
    return None, None, False


def _excel_serial_to_datetime(serial: float) -> dt.datetime | None:
    if not (25569 <= serial <= 60000):  # 1970-01-01 to ~2064
        return None
    base = dt.datetime(1899, 12, 30)
    return base + dt.timedelta(days=serial)


def _unix_epoch_to_datetime(ts: float) -> dt.datetime | None:
    # Support standard POSIX epoch seconds between 2000-01-01 and 2038-01-19
    if not (946_684_800 <= ts <= 2_147_483_647):
        return None
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).replace(tzinfo=None)


def parse_messy_date(
    value: Any,
    *,
    default_year: int | None = None,
    allow_excel_serial: bool = False,
    allow_unix_epoch: bool = False,
) -> tuple[dt.date | dt.datetime | None, bool, bool]:
    """Parse messy date/timestamp strings or native objects.

    Returns (parsed_date_or_dt, has_time_component, ok).
    """
    if is_null_like(value):
        return None, False, True
    if isinstance(value, dt.datetime):
        has_time = (value.hour, value.minute, value.second) != (0, 0, 0)
        return (value if has_time else value.date()), has_time, True
    if isinstance(value, dt.date):
        return value, False, True
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        fval = float(value)
        if allow_excel_serial:
            parsed = _excel_serial_to_datetime(fval)
            if parsed is not None:
                has_time = (parsed.hour, parsed.minute, parsed.second) != (0, 0, 0)
                return (parsed if has_time else parsed.date()), has_time, True
        if allow_unix_epoch:
            parsed = _unix_epoch_to_datetime(fval)
            if parsed is not None:
                has_time = (parsed.hour, parsed.minute, parsed.second) != (0, 0, 0)
                return (parsed if has_time else parsed.date()), has_time, True
        return None, False, False
    if not isinstance(value, str):
        return None, False, False

    s = normalize_nfc(value)
    # Strip optional locale weekday prefix (e.g. 'Thứ năm, 19/06/2025', 'Mon, 2025-06-19')
    s = _WEEKDAY_PREFIX_RE.sub("", s).strip()
    # Stringified Excel serial number in CSV/SQLite text columns (e.g. '45658', '45658.5')
    if allow_excel_serial and re.fullmatch(r"\d{5}(?:\.\d+)?", s):
        parsed = _excel_serial_to_datetime(float(s))
        if parsed is not None:
            has_time = (parsed.hour, parsed.minute, parsed.second) != (0, 0, 0)
            return (parsed if has_time else parsed.date()), has_time, True
    # Stringified Unix epoch seconds in CSV/SQLite text columns (e.g. '1735664400')
    if allow_unix_epoch and re.fullmatch(r"\d{9,10}(?:\.\d+)?", s):
        parsed = _unix_epoch_to_datetime(float(s))
        if parsed is not None:
            has_time = (parsed.hour, parsed.minute, parsed.second) != (0, 0, 0)
            return (parsed if has_time else parsed.date()), has_time, True

    # ISO YYYY-MM-DD[ HH:MM[:SS]]
    m = _ISO_DATE_RE.match(s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            if m.group(4) is not None:
                h, mi, sec = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
                return dt.datetime(y, mo, d, h, mi, sec), True, True
            return dt.date(y, mo, d), False, True
        except ValueError:
            return None, False, False

    # VN DD/MM/YYYY[ HH:MM[:SS]] (or MM/DD/YYYY fallback only when first part <=12 and second >12)
    m = _DMY_DATE_RE.match(s)
    if m:
        p1, p2, y_raw = int(m.group(1)), int(m.group(2)), int(m.group(3))
        y = (2000 + y_raw) if y_raw < 100 else y_raw
        d, mo = (p2, p1) if (p1 <= 12 and p2 > 12) else (p1, p2)
        try:
            if m.group(4) is not None:
                h, mi, sec = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
                return dt.datetime(y, mo, d, h, mi, sec), True, True
            return dt.date(y, mo, d), False, True
        except ValueError:
            return None, False, False

    # Vietnamese text date: '1 thg 1 2025', '10 tháng 1 năm 2025', 'ngày 2 thg 1'
    m = _VN_TEXT_DATE_RE.match(s)
    if m:
        d, mo = int(m.group(1)), int(m.group(2))
        y_grp = m.group(3)
        y = ((2000 + int(y_grp)) if int(y_grp) < 100 else int(y_grp)) if y_grp else default_year
        if y is not None:
            try:
                return dt.date(y, mo, d), False, True
            except ValueError:
                return None, False, False

    # Vietnamese T<month>/<day> shorthand without year (e.g. 'T2/1', 'T10/15') -> infer year from sheet
    m = _TM_DAY_RE.match(s)
    if m and default_year is not None:
        mo, d = int(m.group(1)), int(m.group(2))
        try:
            return dt.date(default_year, mo, d), False, True
        except ValueError:
            return None, False, False

    # DD/MM without year -> infer year from sheet/file label (Rulebook §8)
    m = _DM_ONLY_RE.match(s)
    if m and default_year is not None:
        d, mo = int(m.group(1)), int(m.group(2))
        try:
            return dt.date(default_year, mo, d), False, True
        except ValueError:
            return None, False, False

    return None, False, False


def parse_messy_bool(value: Any) -> tuple[bool | None, bool]:
    if is_null_like(value):
        return None, True
    if isinstance(value, bool):
        return value, True
    if isinstance(value, str):
        low = normalize_nfc(value).lower()
        if low in _BOOL_TRUE:
            return True, True
        if low in _BOOL_FALSE:
            return False, True
    return None, False
