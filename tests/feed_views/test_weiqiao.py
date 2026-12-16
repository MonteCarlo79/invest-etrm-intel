"""feed_views 魏桥: coverage per unit and day over the thermal tables, one day's bids and clearing, and no
exception while the tables do not exist yet (they are created by the first weiqiao load)."""
from datetime import date

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from libs.feed_views.queries import weiqiao_coverage, weiqiao_day


@pytest.fixture
def eng():
    e = create_engine("sqlite://", poolclass=StaticPool)
    with e.begin() as c:
        c.exec_driver_sql("ATTACH DATABASE ':memory:' AS marketdata")
    return e


def thermal_tables(eng):
    with eng.begin() as c:
        c.exec_driver_sql("CREATE TABLE marketdata.thermal_bid_daily (plant_code TEXT, unit TEXT, run_day TEXT,"
                          " segment INTEGER, version INTEGER, mw REAL, price REAL, rated_mw REAL, min_mw REAL,"
                          " start_hot REAL, start_warm REAL, start_cold REAL, source_file TEXT, run_id TEXT)")
        c.exec_driver_sql("CREATE TABLE marketdata.thermal_clear_96 (plant_code TEXT, unit TEXT, trading_day TEXT,"
                          " slot INTEGER, time_label TEXT, mw REAL, mwh REAL, price REAL, label TEXT, on_off TEXT,"
                          " source_file TEXT, run_id TEXT)")


def insert_clear(eng, unit, day):
    with eng.begin() as c:
        c.execute(text("INSERT INTO marketdata.thermal_clear_96 VALUES ('weiqiao', :u, :d, :s, :t, 202.08, 47.539,"
                       " -5.7, NULL, '开机', 'f.xls', 'r1')"),
                  [{"u": unit, "d": day, "s": s, "t": f"{s * 15 // 60:02d}:{s * 15 % 60:02d}"} for s in range(1, 97)])


def insert_bids(eng, unit, day):
    with eng.begin() as c:
        c.execute(text("INSERT INTO marketdata.thermal_bid_daily VALUES ('weiqiao', :u, :d, :g, 1, :mw, :px, 660, 198,"
                       " NULL, NULL, NULL, 'b.png', 'r1')"),
                  [{"u": unit, "d": day, "g": g, "mw": 198.0 + 46 * (g - 1), "px": 780.0 + 10 * g} for g in range(1, 11)])


def test_weiqiao_coverage_is_per_unit_day(eng):
    thermal_tables(eng); insert_clear(eng, "#5", "2026-12-13"); insert_bids(eng, "#5", "2026-12-13")
    cov = weiqiao_coverage(eng, date(2026, 12, 13), date(2026, 12, 13))
    assert list(cov["unit"]) == ["#4", "#5", "#6"]
    assert list(cov["clear"]) == [False, True, False] and list(cov["bid"]) == [False, True, False]


def test_weiqiao_day_returns_bids_and_clearing(eng):
    thermal_tables(eng); insert_clear(eng, "#5", "2026-12-13"); insert_bids(eng, "#5", "2026-12-13")
    d = weiqiao_day(eng, date(2026, 12, 13))
    assert len(d["clear"]) == 96 and len(d["bids"]) == 10


def test_weiqiao_queries_survive_missing_tables(eng):
    cov = weiqiao_coverage(eng, date(2026, 12, 13), date(2026, 12, 13))
    assert len(cov) == 3 and not cov[["bid", "clear"]].any().any()
    assert weiqiao_day(eng, date(2026, 12, 13))["clear"].empty
