"""feed_views 滨州: per-day coverage of the four shandong_storage tables, one day's data, the bid line.
Missing days are gaps, never zeros; a table that does not exist yet reads as no data."""
from datetime import date

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from libs.feed_views.queries import bid_summary, binzhou_coverage, binzhou_day, latest_day, missing_days


@pytest.fixture
def eng():
    e = create_engine("sqlite://", poolclass=StaticPool)
    with e.begin() as c:
        c.exec_driver_sql("ATTACH DATABASE ':memory:' AS marketdata")
    return e


def tables(eng):
    with eng.begin() as c:
        c.exec_driver_sql("CREATE TABLE marketdata.shandong_storage_da_clear_96 (asset_code TEXT, trading_day TEXT,"
                          " component TEXT, slot INTEGER, time_label TEXT, mw REAL, mwh REAL, price REAL)")
        c.exec_driver_sql("CREATE TABLE marketdata.shandong_storage_id_plan_96 (asset_code TEXT, trading_day TEXT,"
                          " minute_of_day INTEGER, time_label TEXT, plan_mw REAL)")
        c.exec_driver_sql("CREATE TABLE marketdata.shandong_storage_freq_clear_h (asset_code TEXT, trading_day TEXT,"
                          " market TEXT, component TEXT, hour INTEGER, won INTEGER, price REAL)")
        c.exec_driver_sql("CREATE TABLE marketdata.shandong_storage_bid_daily (asset_code TEXT, trading_day TEXT,"
                          " mode TEXT, charge REAL, discharge REAL, efficiency REAL, freq_bid INTEGER,"
                          " freq_price REAL, status_24h TEXT)")


def insert_da(eng, day):
    with eng.begin() as c:
        c.execute(text("INSERT INTO marketdata.shandong_storage_da_clear_96 VALUES"
                       " ('binzhou', :d, 'net', :s, :t, 10.0, 2.5, 300.0)"),
                  [{"d": day, "s": s, "t": f"{s * 15 // 60:02d}:{s * 15 % 60:02d}"} for s in range(1, 97)])


def insert_bid(eng, day, mode, charge=None, discharge=None, efficiency=None, freq_price=None):
    with eng.begin() as c:
        c.execute(text("INSERT INTO marketdata.shandong_storage_bid_daily VALUES"
                       " ('binzhou', :d, :m, :c, :dc, :e, :fb, :fp, NULL)"),
                  {"d": day, "m": mode, "c": charge, "dc": discharge, "e": efficiency,
                   "fb": int(mode == "fm"), "fp": freq_price})


def test_coverage_marks_each_dataset_per_day(eng):
    tables(eng)
    insert_da(eng, "2026-12-13"); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="energy")
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert list(cov["trading_day"]) == [date(2026, 12, 12), date(2026, 12, 13), date(2026, 12, 14)]
    assert list(cov["da"]) == [False, True, True] and list(cov["bid"]) == [False, False, True]
    assert latest_day(cov) == date(2026, 12, 14)


def test_missing_days_lists_gaps_not_zeros(eng):
    tables(eng); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="energy")
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert missing_days(cov, ["da", "bid"]) == [date(2026, 12, 12), date(2026, 12, 13)]


def test_binzhou_day_returns_the_days_frames(eng):
    tables(eng); insert_da(eng, "2026-12-14"); insert_bid(eng, "2026-12-14", mode="fm", freq_price=12.0)
    d = binzhou_day(eng, date(2026, 12, 14))
    assert len(d["da"]) == 96 and d["bid"]["mode"] == "fm" and d["id_plan"].empty


def test_bid_summary_copy():
    assert bid_summary(None) == "无申报记录"  # a capture gap, not a claim that the station did not bid
    assert bid_summary({"mode": "energy", "charge": -80.0, "discharge": 60.0, "efficiency": 94.0}) == \
        "电能量：充电 -80 / 放电 60 ¥/MWh，效率 94%"
    assert bid_summary({"mode": "energy", "charge": None, "discharge": None, "efficiency": None}) == \
        "电能量：仅截图申报，无价格"
    assert bid_summary({"mode": "fm", "freq_price": 12.0}) == "调频：报价 12"
    assert bid_summary({"mode": None}) == "已申报（未识别模式）"


def test_binzhou_queries_survive_missing_tables(eng):
    cov = binzhou_coverage(eng, date(2026, 12, 12), date(2026, 12, 14))
    assert len(cov) == 3 and not cov[["bid", "da", "id_plan", "fm"]].any().any()
    d = binzhou_day(eng, date(2026, 12, 14))
    assert d["bid"] is None and d["da"].empty and d["fm"].empty
