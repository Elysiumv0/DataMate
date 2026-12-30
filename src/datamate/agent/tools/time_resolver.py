"""Deterministic Vietnamese business & solar-lunar time window resolver."""

from __future__ import annotations

import calendar as pycal
import csv
import datetime as dt
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field


class ResolvedTimeWindow(BaseModel):
    intent: str
    as_of_date: str
    start_date: str
    end_date: str
    comparison_start: str | None = None
    comparison_end: str | None = None
    label: str
    rule_note: str


class SolarLunarCalendar:
    """Lookup index over calendar.csv for exact Tết and holiday resolution."""

    def __init__(self, rows: list[dict[str, str]] | None = None) -> None:
        self._rows = rows or []

    @classmethod
    def from_csv(cls, path: Path | None) -> SolarLunarCalendar:
        if path is None or not path.exists():
            return cls([])
        with open(path, "r", encoding="utf-8-sig") as f:
            return cls(list(csv.DictReader(f)))

    def tet_window(self, lunar_year: int) -> tuple[dt.date, dt.date] | None:
        """Return (solar date of 23 tháng Chạp (Y-1), solar date of mùng 10 tháng Giêng (Y))."""
        start_d: dt.date | None = None
        end_d: dt.date | None = None
        for r in self._rows:
            try:
                ly = int(r["lunar_year"])
                lm = int(r["lunar_month"])
                ld = int(r["lunar_day"])
                leap = r.get("lunar_leap", "false").lower() == "true"
            except (KeyError, ValueError):
                continue
            if not leap and ly == lunar_year - 1 and lm == 12 and ld == 23:
                start_d = dt.date.fromisoformat(r["date"])
            if not leap and ly == lunar_year and lm == 1 and ld == 10:
                end_d = dt.date.fromisoformat(r["date"])
        if start_d and end_d:
            return start_d, end_d
        return None


def _month_last_day(year: int, month: int) -> int:
    return pycal.monthrange(year, month)[1]


def _prev_month(year: int, month: int) -> tuple[int, int]:
    return (year - 1, 12) if month == 1 else (year, month - 1)


def resolve_time_window(
    *,
    intent: str,
    as_of_date: str,
    year: int | None = None,
    month: int | None = None,
    quarter: int | None = None,
    n_days: int | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    calendar: SolarLunarCalendar | None = None,
) -> ResolvedTimeWindow:
    """Deterministically resolve Vietnamese time expressions against as_of_date."""
    as_of = dt.date.fromisoformat(as_of_date)
    norm = intent.strip().lower()

    if norm == "today":
        prev = as_of - dt.timedelta(days=1)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=as_of.isoformat(),
            end_date=as_of.isoformat(),
            comparison_start=prev.isoformat(),
            comparison_end=prev.isoformat(),
            label=f"Hôm nay ({as_of.isoformat()})",
            rule_note="Chỉ tính phát sinh trong ngày as_of_date.",
        )

    if norm == "yesterday":
        y = as_of - dt.timedelta(days=1)
        p = y - dt.timedelta(days=1)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=y.isoformat(),
            end_date=y.isoformat(),
            comparison_start=p.isoformat(),
            comparison_end=p.isoformat(),
            label=f"Hôm qua ({y.isoformat()})",
            rule_note="Ngày liền trước as_of_date.",
        )

    if norm == "this_week":
        monday = as_of - dt.timedelta(days=as_of.weekday())
        prev_mon = monday - dt.timedelta(days=7)
        prev_end = as_of - dt.timedelta(days=7)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=monday.isoformat(),
            end_date=as_of.isoformat(),
            comparison_start=prev_mon.isoformat(),
            comparison_end=prev_end.isoformat(),
            label=f"Tuần này ({monday.isoformat()} đến {as_of.isoformat()})",
            rule_note="Tuần bắt đầu thứ Hai, tính đến hết as_of_date.",
        )

    if norm == "last_week":
        this_mon = as_of - dt.timedelta(days=as_of.weekday())
        prev_mon = this_mon - dt.timedelta(days=7)
        prev_sun = this_mon - dt.timedelta(days=1)
        prev2_mon = prev_mon - dt.timedelta(days=7)
        prev2_sun = prev_mon - dt.timedelta(days=1)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=prev_mon.isoformat(),
            end_date=prev_sun.isoformat(),
            comparison_start=prev2_mon.isoformat(),
            comparison_end=prev2_sun.isoformat(),
            label=f"Tuần trước ({prev_mon.isoformat()} đến {prev_sun.isoformat()})",
            rule_note="Cả tuần liền trước, từ thứ Hai đến Chủ nhật.",
        )

    if norm in ("this_month", "this_month_mtd"):
        s = dt.date(as_of.year, as_of.month, 1)
        py, pm = _prev_month(as_of.year, as_of.month)
        comp_s = dt.date(py, pm, 1)
        comp_e = dt.date(py, pm, min(as_of.day, _month_last_day(py, pm)))
        return ResolvedTimeWindow(
            intent="this_month_mtd",
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=as_of.isoformat(),
            comparison_start=comp_s.isoformat(),
            comparison_end=comp_e.isoformat(),
            label=f"Tháng này ({s.isoformat()} đến {as_of.isoformat()})",
            rule_note="MTD từ ngày 1 đến hết as_of_date; so với tháng trước lấy cùng số ngày.",
        )

    if norm == "last_month":
        py, pm = _prev_month(as_of.year, as_of.month)
        s = dt.date(py, pm, 1)
        e = dt.date(py, pm, _month_last_day(py, pm))
        p2y, p2m = _prev_month(py, pm)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=e.isoformat(),
            comparison_start=dt.date(p2y, p2m, 1).isoformat(),
            comparison_end=dt.date(p2y, p2m, _month_last_day(p2y, p2m)).isoformat(),
            label=f"Tháng {pm}/{py} ({s.isoformat()} đến {e.isoformat()})",
            rule_note="Trọn tháng liền trước.",
        )

    if norm == "month":
        if month is None or not (1 <= month <= 12):
            raise ValueError("intent='month' requires month in 1..12")
        y = year if year is not None else (as_of.year if month <= as_of.month else as_of.year - 1)
        s = dt.date(y, month, 1)
        e = dt.date(y, month, _month_last_day(y, month))
        # Clamp end_date if it is the current month containing as_of
        if y == as_of.year and month == as_of.month and e > as_of:
            e = as_of
        py, pm = _prev_month(y, month)
        comp_s = dt.date(py, pm, 1)
        comp_e = dt.date(py, pm, min(e.day, _month_last_day(py, pm)) if e == as_of else _month_last_day(py, pm))
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=e.isoformat(),
            comparison_start=comp_s.isoformat(),
            comparison_end=comp_e.isoformat(),
            label=f"Tháng {month}/{y} ({s.isoformat()} đến {e.isoformat()})",
            rule_note="Tháng không ghi năm lấy năm nay nếu không sau as_of_date, ngược lại lấy năm trước.",
        )

    if norm == "quarter":
        if quarter is None or not (1 <= quarter <= 4):
            raise ValueError("intent='quarter' requires quarter in 1..4")
        start_m = (quarter - 1) * 3 + 1
        end_m = start_m + 2
        curr_q = (as_of.month - 1) // 3 + 1
        y = year if year is not None else (as_of.year if quarter <= curr_q else as_of.year - 1)
        s = dt.date(y, start_m, 1)
        e = min(dt.date(y, end_m, _month_last_day(y, end_m)), as_of) if y == as_of.year else dt.date(y, end_m, _month_last_day(y, end_m))
        prev_q = 4 if quarter == 1 else quarter - 1
        prev_qy = y - 1 if quarter == 1 else y
        ps_m = (prev_q - 1) * 3 + 1
        pe_m = ps_m + 2
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=e.isoformat(),
            comparison_start=dt.date(prev_qy, ps_m, 1).isoformat(),
            comparison_end=dt.date(prev_qy, pe_m, _month_last_day(prev_qy, pe_m)).isoformat(),
            label=f"Quý {quarter}/{y} ({s.isoformat()} đến {e.isoformat()})",
            rule_note="Quý dương lịch 3 tháng/quý.",
        )

    if norm == "ytd":
        s = dt.date(as_of.year, 1, 1)
        comp_s = dt.date(as_of.year - 1, 1, 1)
        comp_e = dt.date(as_of.year - 1, as_of.month, min(as_of.day, _month_last_day(as_of.year - 1, as_of.month)))
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=as_of.isoformat(),
            comparison_start=comp_s.isoformat(),
            comparison_end=comp_e.isoformat(),
            label=f"Từ đầu năm {as_of.year} đến {as_of.isoformat()}",
            rule_note="Từ 01/01 đến hết as_of_date.",
        )

    if norm == "last_n_days":
        if n_days is None or n_days < 1:
            raise ValueError("intent='last_n_days' requires n_days >= 1")
        s = as_of - dt.timedelta(days=n_days - 1)
        comp_e = s - dt.timedelta(days=1)
        comp_s = comp_e - dt.timedelta(days=n_days - 1)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=as_of.isoformat(),
            comparison_start=comp_s.isoformat(),
            comparison_end=comp_e.isoformat(),
            label=f"{n_days} ngày gần nhất ({s.isoformat()} đến {as_of.isoformat()})",
            rule_note="N ngày liền nhau kể cả as_of_date.",
        )

    if norm == "tet":
        target_y = year if year is not None else as_of.year
        if calendar is None:
            raise ValueError("SolarLunarCalendar (calendar.csv) is required for intent='tet'")
        win = calendar.tet_window(target_y)
        if win is None:
            raise ValueError(f"Tết window for lunar year {target_y} not found in calendar.csv")
        s, e = win
        span_days = (e - s).days + 1
        comp_e = s - dt.timedelta(days=1)
        comp_s = comp_e - dt.timedelta(days=span_days - 1)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=e.isoformat(),
            comparison_start=comp_s.isoformat(),
            comparison_end=comp_e.isoformat(),
            label=f"Dịp Tết {target_y} ({s.isoformat()} đến {e.isoformat()})",
            rule_note="23 tháng Chạp đến hết mùng 10 tháng Giêng; kỳ so sánh là cùng số ngày ngay trước Tết.",
        )

    if norm == "custom_range":
        if not start_date or not end_date:
            raise ValueError("intent='custom_range' requires start_date and end_date (YYYY-MM-DD)")
        s = dt.date.fromisoformat(start_date)
        e = dt.date.fromisoformat(end_date)
        return ResolvedTimeWindow(
            intent=norm,
            as_of_date=as_of_date,
            start_date=s.isoformat(),
            end_date=e.isoformat(),
            label=f"Từ {s.isoformat()} đến {e.isoformat()}",
            rule_note="Khoảng ngày tùy chỉnh (bao gồm cả hai đầu mút).",
        )

    raise ValueError(f"Unsupported time intent: {intent!r}")


_VI_WEEKDAYS = ("Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ Nhật")


def format_as_of_context(as_of_date: str) -> str:
    """Provide pure objective calendar context (date + weekday) without hard-coded phrase lists."""
    d = dt.date.fromisoformat(as_of_date)
    return f"as_of_date: {as_of_date} ({_VI_WEEKDAYS[d.weekday()]})"
