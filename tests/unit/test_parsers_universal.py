"""Unit tests locking universal production DE parser, header detection, and typing invariants."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from datamate.core.config import DataMateConfig
from datamate.ingestion.parsers import (
    detect_header_row,
    parse_messy_bool,
    parse_messy_date,
    parse_messy_number,
    parse_number_with_unit,
    slugify_identifier,
)
from datamate.ingestion.pipeline import IngestPipeline


def test_universal_number_and_date_standards() -> None:
    # ISO/SI space-grouped thousands & IEEE scientific notation
    assert parse_messy_number("17 500 000") == (17500000, True)
    assert parse_messy_number("120 000") == (120000, True)
    assert parse_messy_number("2.25E+07") == (22500000, True)
    assert parse_messy_number("1E+06") == (1000000, True)
    # Tight alphabetic unit suffix
    assert parse_number_with_unit("13h") == (13, "h", True)

    # ISO-8601 timestamp with timezone offset (+07:00, Z)
    d_tz, has_t, ok = parse_messy_date("2025-01-01T08:30:42+07:00")
    assert ok and has_t and d_tz == dt.datetime(2025, 1, 1, 8, 30, 42)
    # Locale weekday prefix stripping
    d_wk, _, ok_wk = parse_messy_date("Thứ năm, 19/06/2025")
    assert ok_wk and d_wk == dt.date(2025, 6, 19)
    d_en, _, ok_en = parse_messy_date("Mon, 2025-06-19")
    assert ok_en and d_en == dt.date(2025, 6, 19)

    # Single-letter 'x' is NOT a boolean literal (keeps attendance matrices as string)
    assert parse_messy_bool("x") == (None, False)
    assert parse_messy_bool("true") == (True, True)
    # Pure punctuation fallback="" must never raise IndexError
    assert slugify_identifier("---???", fallback="") == ""


def test_matrix_header_detection_and_repeated_headers_and_modal_year(tmp_path: Path) -> None:
    # Matrix header row with sequential day labels 1..10 must beat data row 1 ('HS0001', date, 'x', 'x')
    grid = [
        ["SỔ ĐIỂM DANH", "", "", "", "", "", "", "", "", "", "", "", "", ""],
        ["Mã HS", "Họ tên", "Lớp", "Tháng", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10"],
        ["HS0001", "Lý Nghĩa Diệu", "6A", dt.date(2025, 9, 1), "", "x", "x", "x", "x", "P", "x", "x", "K", "x"],
        ["HS0002", "Trần An", "6A", dt.date(2025, 9, 1), "x", "x", "CP", "x", "x", "x", "x", "x", "x", "x"],
    ]
    assert detect_header_row(grid) == 1

    # Repeated paginated header rows + partial DD/MM date rescued via empirical modal year + MST stays string
    csv_p = tmp_path / "hoa_don.csv"
    csv_p.write_text(
        "\n".join(
            [
                "ky_hieu,so_hoa_don,ngay_lap,mst_nguoi_mua,so_tien",
                "1C25T,0001,2025-07-01,0101234567,1 500 000",
                "1C25T,0002,2025-07-02,0101234567-001,2.5E+06",
                "KY HIEU,SO HOA DON,NGAY LAP,MST NGUOI MUA,SO TIEN",
                "1C25T,0003,15/7,0109998887,300 000",
            ]
        ),
        encoding="utf-8",
    )
    pipe = IngestPipeline(DataMateConfig(data_root=tmp_path / ".dm"))
    snap, dq = pipe.ingest_files(workspace_id="ws_u", input_files=[("hoa_don.csv", csv_p)])
    assert dq.overall_status == "pass"
    assert dq.total_silver_rows == 3
    assert dq.total_quarantined_rows == 0
    assert dq.all_rows_conserved is True
    st = snap.silver_tables[0]
    types = {c.name: c.inferred_type for c in st.columns}
    assert types["mst_nguoi_mua"] == "string"
    assert types["ngay_lap"] == "date"
    assert types["so_tien"] == "integer"
