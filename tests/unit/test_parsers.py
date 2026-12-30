"""Unit tests for Vietnamese normalization, dirty money/date parsing, header & subtotal detection."""

from __future__ import annotations

import datetime as dt
import unicodedata

from datamate.ingestion.parsers import (
    detect_header_row,
    extract_year_from_label,
    fold_vietnamese,
    is_subtotal_row,
    normalize_nfc,
    parse_messy_date,
    parse_messy_number,
    parse_number_with_unit,
    slugify_identifier,
)


def test_vietnamese_nfc_and_folding():
    # Decomposed NFD string vs NFC string must normalize identically
    nfd = unicodedata.normalize("NFD", "Cà phê sữa đá (M)\u200b")
    assert normalize_nfc(nfd) == "Cà phê sữa đá (M)"
    assert fold_vietnamese(nfd) == "ca phe sua da m"
    assert fold_vietnamese("Đường Biên Hòa 1kg") == "duong bien hoa 1kg"
    assert slugify_identifier("Nhóm hàng(3 Cấp)") == "nhom_hang_3_cap"
    assert slugify_identifier("MaHoaDon") == "ma_hoa_don"
    assert slugify_identifier("SoBanHang") == "so_ban_hang"


def test_messy_vietnamese_numbers_and_units():
    assert parse_messy_number("35,000") == (35000, True)
    assert parse_messy_number("-53.500đ", dot_as_thousands=True) == (-53500, True)
    assert parse_messy_number("53.500đ", dot_as_thousands=True) == (53500, True)
    assert parse_messy_number("39k") == (39000, True)
    assert parse_messy_number("35k5") == (35500, True)
    assert parse_messy_number("2tr900") == (2900000, True)
    assert parse_messy_number("1tr090") == (1090000, True)
    assert parse_messy_number("1tr") == (1000000, True)
    assert parse_messy_number("1,82tr") == (1820000, True)
    assert parse_messy_number("1,0584tr") == (1058400, True)
    assert parse_messy_number("(120,000)") == (-120000, True)
    assert parse_messy_number("1.500.000 VNĐ") == (1500000, True)
    assert parse_messy_number("-") == (None, True)
    assert parse_messy_number("không phải số") == (None, False)

    # Number + attached unit (simple & compound units containing digits)
    assert parse_number_with_unit("3 chai") == (3, "chai", True)
    assert parse_number_with_unit("2.5 kg") == (2.5, "kg", True)
    assert parse_number_with_unit("1 m3") == (1, "m3", True)
    assert parse_number_with_unit("2 xe 4m3") == (2, "xe 4m3", True)
    assert parse_number_with_unit("1 bao 25kg") == (1, "bao 25kg", True)
    assert parse_number_with_unit("1 hộp 30") == (1, "hộp 30", True)
    assert parse_number_with_unit(4.0) == (4, None, True)


def test_messy_dates_and_sheet_year_inference():
    assert extract_year_from_label("Tháng 02-2025") == 2025
    assert extract_year_from_label("04.2026") == 2026
    assert parse_messy_date("01/04/2025") == (dt.date(2025, 4, 1), False, True)
    assert parse_messy_date("2026-08-15 14:30:00") == (dt.datetime(2026, 8, 15, 14, 30, 0), True, True)
    # Year-less date resolved via sheet year (Rulebook §8)
    assert parse_messy_date("15/03", default_year=2025) == (dt.date(2025, 3, 15), False, True)
    assert parse_messy_date("15/03", default_year=None) == (None, False, False)
    # Vietnamese text dates ('1 thg 1 2025', '10 tháng 1 năm 2025') and Excel serial dates (45689.0)
    assert parse_messy_date("1 thg 1 2025") == (dt.date(2025, 1, 1), False, True)
    assert parse_messy_date("10 tháng 1 năm 2025") == (dt.date(2025, 1, 10), False, True)
    assert parse_messy_date("ngày 2 thg 3", default_year=2025) == (dt.date(2025, 3, 2), False, True)
    assert parse_messy_date(45689.0, allow_excel_serial=True) == (dt.date(2025, 2, 1), False, True)
    assert parse_messy_date("45658", allow_excel_serial=True) == (dt.date(2025, 1, 1), False, True)
    assert parse_messy_date("45658", allow_excel_serial=False) == (None, False, False)
    # Dot-separated DD.MM.YYYY, T<m>/<d> shorthand, and POSIX Unix epoch seconds
    assert parse_messy_date("01.03.2025") == (dt.date(2025, 3, 1), False, True)
    assert parse_messy_date("T2/1", default_year=2025) == (dt.date(2025, 2, 1), False, True)
    assert parse_messy_date(1735689600, allow_unix_epoch=True) == (dt.date(2025, 1, 1), False, True)
    assert parse_messy_date(1735689600, allow_unix_epoch=False) == (None, False, False)


def test_header_and_subtotal_detection():
    grid = [
        ["Hàng", "", "", "Tiền", "", ""],
        ["Tên hàng", "Số lượng", "Đơn vị", "Giá lẻ", "Trị giá", "Ngày"],
        ["Cà phê sữa (M)", 2, "ly", "35.000đ", "70.000đ", "01/02/2025"],
    ]
    assert detect_header_row(grid) == 1

    assert is_subtotal_row(["Tổng cộng", "", "", "", 1500000]) is True
    assert is_subtotal_row(["Tổng tháng", "", "", 500000]) is True
    assert is_subtotal_row(["Ghi chú: số liệu ghi tay", "", ""]) is True
    assert is_subtotal_row(["Total:", "", 500]) is True
    # Interleaved daily subtotal with leading numeric columns and blank order-id cell
    assert is_subtotal_row([5777000, 5852000, "", "Cộng ngày 21/05/2025", "21/05/2025", "Hoàn thành"]) is True
    # Product name containing "Total" brand must NOT be flagged as subtotal!
    assert is_subtotal_row(["SP0058", 1.0, "", "Bay thợ hồ Total 160mm", "dụng cụ"]) is False

    from datamate.ingestion.parsers import extract_split_stem
    assert extract_split_stem("order_all_20250601_20250630.xlsx") == ("order_all", True)
    assert extract_split_stem("order_all_20250701_20250731.xlsx") == ("order_all", True)
