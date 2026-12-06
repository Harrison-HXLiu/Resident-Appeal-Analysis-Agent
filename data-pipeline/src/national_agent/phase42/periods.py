"""Quarter helpers shared by the fact pack and the reference cohort statistics."""
from __future__ import annotations

QUARTER_CN = {1: "一", 2: "二", 3: "三", 4: "四"}

_LAST_DAY = {1: 31, 2: 28, 3: 31, 4: 30, 5: 31, 6: 30, 7: 31, 8: 31, 9: 30, 10: 31, 11: 30, 12: 31}


def parse_quarter(quarter: str) -> tuple[int, int]:
    year_s, q_s = quarter.split("-Q")
    return int(year_s), int(q_s)


def previous_quarter(quarter: str) -> str:
    year, q = parse_quarter(quarter)
    if q == 1:
        return f"{year - 1}-Q4"
    return f"{year}-Q{q - 1}"


def quarter_label(quarter: str) -> str:
    year, q = parse_quarter(quarter)
    return f"{year}年第{QUARTER_CN[q]}季度"


def quarter_bounds(quarter: str) -> tuple[str, str]:
    year, q = parse_quarter(quarter)
    start_month = (q - 1) * 3 + 1
    end_month = start_month + 2
    last_day = _LAST_DAY[end_month]
    if end_month == 2 and (year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)):
        last_day = 29
    return f"{year}-{start_month:02d}-01", f"{year}-{end_month:02d}-{last_day:02d}"


def quarter_day_count(quarter: str) -> int:
    from datetime import date

    start, end = quarter_bounds(quarter)
    start_d = date(*(int(p) for p in start.split("-")))
    end_d = date(*(int(p) for p in end.split("-")))
    return (end_d - start_d).days + 1
