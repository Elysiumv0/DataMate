"""Security-hardened, high-throughput readers for CSV, XLSX (calamine/openpyxl), and SQLite."""

from __future__ import annotations

import csv
import io
import sqlite3
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from datamate.core.config import IngestLimits
from datamate.ingestion.parsers import (
    deduplicate_column_names,
    detect_header_row,
    extract_year_from_label,
    is_blank_row,
    normalize_nfc,
)


class IngestSecurityError(ValueError):
    """Raised when an input file violates security/resource guardrails (zip bomb, size limit, etc.)."""


@dataclass
class RawTablePart:
    """One raw tabular slice extracted from a CSV file, an XLSX sheet, or a SQLite table."""

    source_file: str
    source_sheet_or_table: str
    source_kind: str  # csv | xlsx | sqlite
    default_year: int | None
    headers_clean: list[str]
    headers_raw: list[str]
    rows: list[list[Any]]
    bronze_raw_rows: int
    header_and_preamble_rows: int


def _validate_xlsx_zip_safety(path: Path, limits: IngestLimits) -> None:
    """Protect against XLSX zip bombs and path traversal entries before parsing."""
    if not zipfile.is_zipfile(path):
        raise IngestSecurityError(f"Invalid XLSX archive: {path.name}")
    total_uncompressed = 0
    with zipfile.ZipFile(path, "r") as zf:
        for info in zf.infolist():
            if ".." in info.filename.replace("\\", "/").split("/"):
                raise IngestSecurityError(f"Path traversal entry inside XLSX: {info.filename}")
            total_uncompressed += info.file_size
            if total_uncompressed > limits.max_zip_uncompressed_bytes:
                raise IngestSecurityError(
                    f"XLSX uncompressed size exceeds limit ({limits.max_zip_uncompressed_bytes} bytes)"
                )


def _trim_trailing_empty_columns(
    header_row: list[Any], data_rows: list[list[Any]]
) -> tuple[list[Any], list[list[Any]]]:
    """Strip completely empty trailing columns common in exported spreadsheets."""
    max_col = len(header_row)
    for r in data_rows[:200]:
        if len(r) > max_col:
            max_col = len(r)

    # Find last column index with any non-empty header or sampled cell
    last_used = -1
    for c_idx in range(max_col):
        h_val = header_row[c_idx] if c_idx < len(header_row) else None
        if h_val not in (None, ""):
            last_used = c_idx
            continue
        for r in data_rows[:500]:
            if c_idx < len(r) and r[c_idx] not in (None, ""):
                last_used = c_idx
                break

    width = max(0, last_used + 1)
    trimmed_header = [header_row[i] if i < len(header_row) else None for i in range(width)]
    trimmed_rows: list[list[Any]] = []
    for r in data_rows:
        if len(r) >= width:
            trimmed_rows.append(list(r[:width]))
        else:
            trimmed_rows.append(list(r) + [None] * (width - len(r)))
    return trimmed_header, trimmed_rows


def _build_part_from_grid(
    *,
    source_file: str,
    source_sheet_or_table: str,
    source_kind: str,
    grid: list[list[Any]],
    limits: IngestLimits,
) -> RawTablePart | None:
    if not grid:
        return None
    bronze_raw_rows = len(grid)
    header_idx = detect_header_row(grid, max_scan=limits.max_header_scan_rows)
    header_row = grid[header_idx]
    data_rows = grid[header_idx + 1 :]
    if is_blank_row(header_row) and not data_rows:
        return None

    trimmed_header, trimmed_rows = _trim_trailing_empty_columns(header_row, data_rows)
    if not trimmed_header:
        return None
    if len(trimmed_header) > limits.max_columns_per_table:
        raise IngestSecurityError(
            f"Column count {len(trimmed_header)} exceeds max_columns_per_table={limits.max_columns_per_table}"
        )
    if len(trimmed_rows) > limits.max_rows_per_table:
        raise IngestSecurityError(
            f"Row count {len(trimmed_rows)} exceeds max_rows_per_table={limits.max_rows_per_table}"
        )

    clean_cols, orig_cols = deduplicate_column_names(
        [normalize_nfc(str(c)) if c not in (None, "") else "" for c in trimmed_header]
    )
    default_year = extract_year_from_label(source_sheet_or_table) or extract_year_from_label(source_file)
    return RawTablePart(
        source_file=source_file,
        source_sheet_or_table=source_sheet_or_table,
        source_kind=source_kind,
        default_year=default_year,
        headers_clean=clean_cols,
        headers_raw=orig_cols,
        rows=trimmed_rows,
        bronze_raw_rows=bronze_raw_rows,
        header_and_preamble_rows=header_idx + 1,
    )


def read_csv_file(path: Path, original_filename: str, limits: IngestLimits) -> list[RawTablePart]:
    raw_bytes = path.read_bytes()
    if len(raw_bytes) > limits.max_file_size_bytes:
        raise IngestSecurityError(f"CSV file exceeds size limit: {original_filename}")

    if raw_bytes.startswith(b"\xef\xbb\xbf"):
        text = raw_bytes.decode("utf-8-sig", errors="replace")
    else:
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_bytes.decode("cp1252", errors="replace")

    sample_lines = text.splitlines()[:10]
    if not sample_lines:
        return []
    delim = ","
    first_non_empty = next((l for l in sample_lines if l.strip()), "")
    if first_non_empty.count(";") > first_non_empty.count(",") and first_non_empty.count(";") >= 2:
        delim = ";"
    elif first_non_empty.count("\t") > first_non_empty.count(",") and first_non_empty.count("\t") >= 2:
        delim = "\t"

    reader = csv.reader(io.StringIO(text), delimiter=delim)
    grid = [list(row) for row in reader]
    part = _build_part_from_grid(
        source_file=original_filename,
        source_sheet_or_table=Path(original_filename).stem,
        source_kind="csv",
        grid=grid,
        limits=limits,
    )
    return [part] if part else []


def read_xlsx_file(path: Path, original_filename: str, limits: IngestLimits) -> list[RawTablePart]:
    if path.stat().st_size > limits.max_file_size_bytes:
        raise IngestSecurityError(f"XLSX file exceeds size limit: {original_filename}")
    _validate_xlsx_zip_safety(path, limits)

    parts: list[RawTablePart] = []
    try:
        from python_calamine import CalamineWorkbook

        wb = CalamineWorkbook.from_path(str(path))
        sheet_names = wb.sheet_names
        if len(sheet_names) > limits.max_sheets_per_workbook:
            raise IngestSecurityError(
                f"XLSX sheet count {len(sheet_names)} exceeds limit {limits.max_sheets_per_workbook}"
            )
        for sname in sheet_names:
            grid = wb.get_sheet_by_name(sname).to_python(skip_empty_area=False)
            part = _build_part_from_grid(
                source_file=original_filename,
                source_sheet_or_table=normalize_nfc(sname),
                source_kind="xlsx",
                grid=grid,
                limits=limits,
            )
            if part is not None:
                parts.append(part)
        return parts
    except IngestSecurityError:
        raise
    except Exception:
        # Fallback to openpyxl read-only (cached formula values only, no macros executed)
        import openpyxl

        wb_ox = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            sheet_names = wb_ox.sheetnames
            if len(sheet_names) > limits.max_sheets_per_workbook:
                raise IngestSecurityError(
                    f"XLSX sheet count {len(sheet_names)} exceeds limit {limits.max_sheets_per_workbook}"
                )
            for sname in sheet_names:
                ws = wb_ox[sname]
                grid = [list(r) for r in ws.iter_rows(values_only=True)]
                part = _build_part_from_grid(
                    source_file=original_filename,
                    source_sheet_or_table=normalize_nfc(sname),
                    source_kind="xlsx",
                    grid=grid,
                    limits=limits,
                )
                if part is not None:
                    parts.append(part)
        finally:
            wb_ox.close()
        return parts


def read_sqlite_file(path: Path, original_filename: str, limits: IngestLimits) -> list[RawTablePart]:
    if path.stat().st_size > limits.max_file_size_bytes:
        raise IngestSecurityError(f"SQLite file exceeds size limit: {original_filename}")

    uri = f"file:{path.resolve().as_posix()}?mode=ro&immutable=1"
    con = sqlite3.connect(uri, uri=True)
    parts: list[RawTablePart] = []
    try:
        cur = con.cursor()
        tables = [
            r[0]
            for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        for tname in tables:
            safe_t = tname.replace('"', '""')
            col_info = cur.execute(f'PRAGMA table_info("{safe_t}")').fetchall()
            raw_cols = [str(c[1]) for c in col_info]
            if not raw_cols:
                continue
            if len(raw_cols) > limits.max_columns_per_table:
                raise IngestSecurityError(f"SQLite table {tname} exceeds max columns")
            rows = [list(r) for r in cur.execute(f'SELECT * FROM "{safe_t}"').fetchall()]
            if len(rows) > limits.max_rows_per_table:
                raise IngestSecurityError(f"SQLite table {tname} exceeds max rows")
            clean_cols, orig_cols = deduplicate_column_names(raw_cols)
            parts.append(
                RawTablePart(
                    source_file=original_filename,
                    source_sheet_or_table=normalize_nfc(tname),
                    source_kind="sqlite",
                    default_year=extract_year_from_label(tname),
                    headers_clean=clean_cols,
                    headers_raw=orig_cols,
                    rows=rows,
                    bronze_raw_rows=len(rows),
                    header_and_preamble_rows=0,
                )
            )
    finally:
        con.close()
    return parts


def read_source_file(
    path: Path, original_filename: str, limits: IngestLimits
) -> list[RawTablePart]:
    ext = Path(original_filename).suffix.lower()
    if ext == ".csv":
        return read_csv_file(path, original_filename, limits)
    if ext == ".xlsx":
        return read_xlsx_file(path, original_filename, limits)
    if ext in (".sqlite", ".db", ".sqlite3"):
        return read_sqlite_file(path, original_filename, limits)
    return []
