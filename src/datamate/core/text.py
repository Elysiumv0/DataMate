"""Shared Vietnamese text normalization, accent folding, and SQL-safe identifier utilities."""

from __future__ import annotations

import re
import unicodedata

_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_WHITESPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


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
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = s.lower()
    slug = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    if not slug:
        slug = fallback
    if slug[0].isdigit():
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
