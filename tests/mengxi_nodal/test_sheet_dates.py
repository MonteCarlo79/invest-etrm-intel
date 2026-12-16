"""dispatch_zones.resolve_sheet_date / tab_md / stale_copies — the shared sheet-dating rule."""
from datetime import date

from services.mengxi_nodal.dispatch_zones import resolve_sheet_date, stale_copies, tab_md


def test_tab_md_tolerates_spaces_and_skips_other_sheets():
    assert tab_md("12.03 ") == (12, 3) and tab_md(" 9.1") == (9, 1)
    assert tab_md("电力交易调度计划") is None


def test_resolve_sheet_date():
    assert resolve_sheet_date(date(2026, 12, 6), (12, 7), 2026) == date(2026, 12, 7)     # stale A2: tab wins
    assert resolve_sheet_date(date(2026, 12, 4), (10, 4), 2026) == date(2026, 12, 4)     # mistyped tab: A2 wins
    assert resolve_sheet_date(date(2029, 12, 13), (12, 13), 2026) == date(2026, 12, 13)  # A2 year typo ignored
    assert resolve_sheet_date(date(2026, 12, 31), (1, 1), 2026) == date(2027, 1, 1)      # across new year
    assert resolve_sheet_date(None, (12, 3), 2026) == date(2026, 12, 3)
    assert resolve_sheet_date(date(2026, 12, 3), None, 2026) == date(2026, 12, 3)
    assert resolve_sheet_date(None, (12, 3), None) is None


def test_stale_copies():
    d10, d11, sig = date(2026, 11, 10), date(2026, 11, 11), ((5.0,),) * 96
    assert stale_copies({"11.10": (d10, d10, sig), "11.11": (d11, d10, sig)}) == {"11.11"}
    assert stale_copies({"11.10": (d10, d10, sig), "11.11": (d11, d10, ((6.0,),) * 96)}) == set()
