# tests/option_engine/test_scans_signals.py
"""Deterministic weekly market-signal scans — pure compute_* cores, no DB."""
from datetime import date, timedelta

import numpy as np
import pandas as pd

from services.option_engine.scout import scans_signals as ss

WS, WE = date(2026, 11, 28), date(2026, 12, 4)   # Sat..Fri


def test_brief_week_sat_to_fri():
    assert ss.brief_week(date(2026, 12, 7)) == (WS, WE, "2026-W49")
    # run on a Saturday -> the Sat-Fri week that ended the day before
    assert ss.brief_week(date(2026, 12, 5)) == (WS, WE, "2026-W49")
    # run on a Friday -> previous complete week (ends strictly before run)
    assert ss.brief_week(date(2026, 12, 4)) == (
        date(2026, 11, 21), date(2026, 11, 27), "2026-W48")


def _daily(prov, n_weeks, cur_days=7, cur_rt=0.5, base_rt=0.3, spread=0.4,
           cur_spread=0.4, da=0.3):
    rows = []
    rng = np.random.default_rng(0)
    for w in range(-n_weeks, 1):
        start = WS + timedelta(days=7 * w)
        for d in range(7):
            if w == 0 and d >= cur_days:
                continue
            rt = (cur_rt if w == 0 else base_rt + rng.uniform(-0.02, 0.02))
            sp = cur_spread if w == 0 else spread + rng.uniform(-0.05, 0.05)
            rows.append({"province": prov, "report_date": start + timedelta(days=d),
                         "da_avg": da if w == 0 else da + rng.uniform(-0.02, 0.02),
                         "rt_avg": rt,
                         "rt_max": rt + sp / 2, "rt_min": rt - sp / 2})
    return pd.DataFrame(rows)


def test_price_level_fires_at_p90():
    cands, skips = ss.compute_price_signals(_daily("山东", 52), WS, WE)
    c = [x for x in cands if x["scan_key"] == "price_level_rt"]
    assert len(c) == 1
    ev = c[0]["evidence"]
    assert c[0]["kind"] == "signal" and c[0]["asset_type"] == "market"
    assert c[0]["province"] == "山东"
    assert ev["direction"] == "high" and ev["percentile"] >= 90
    assert abs(ev["week_value_yuan_mwh"] - 500.0) < 1e-6      # 0.5 yuan/kWh
    assert ev["n_weeks"] == 52 and ev["days_covered"] == 7
    assert ev["window"] == "2026-11-28..2026-12-04"
    # DA flat and spread flat -> no signal for them
    assert not [x for x in cands if x["scan_key"] in ("price_level_da", "intraday_spread")]


def test_price_level_low_and_spread():
    df = _daily("广东", 52, cur_rt=0.1, cur_spread=1.0)
    cands, _ = ss.compute_price_signals(df, WS, WE)
    by = {x["scan_key"]: x["evidence"] for x in cands}
    assert by["price_level_rt"]["direction"] == "low"
    assert by["intraday_spread"]["direction"] == "high"
    assert abs(by["intraday_spread"]["week_value_yuan_mwh"] - 1000.0) < 1e-6


def test_partial_week_skipped_with_reason():
    cands, skips = ss.compute_price_signals(_daily("山东", 52, cur_days=5), WS, WE)
    assert cands == []
    rt = [s for s in skips if s["scan_key"] == "price_level_rt"]
    assert rt and "5/7" in rt[0]["reason"] and rt[0]["province"] == "山东"


def test_rt_and_da_judged_separately():
    df = _daily("山东", 52)
    df.loc[(df.report_date >= date(2026, 12, 2)), "da_avg"] = np.nan   # DA 4/7
    cands, skips = ss.compute_price_signals(df, WS, WE)
    assert any(x["scan_key"] == "price_level_rt" for x in cands)
    da = [s for s in skips if s["scan_key"] == "price_level_da"]
    assert da and "4/7" in da[0]["reason"]


def test_short_history_skipped():
    cands, skips = ss.compute_price_signals(_daily("山东", 20), WS, WE)
    assert cands == []
    assert any("26" in s["reason"] for s in skips if s["scan_key"] == "price_level_rt")


def _hourly(prov, wind_fn, years=(2025, 2026), solar=100.0, load=1000.0,
            drop_frac=0.0):
    idx = pd.date_range("2025-01-01", "2026-12-04 23:00", freq="h")
    df = pd.DataFrame({"province": prov, "ts_cst": idx})
    df["wind_mw"] = [wind_fn(t) for t in idx]
    df["solar_mw"] = solar
    df["load_mw"] = load
    if drop_frac:
        df = df.sample(frac=1 - drop_frac, random_state=1).sort_values("ts_cst")
    return df


def test_wind_strongest_week_and_yoy():
    def wind(t):
        if t.year == 2026:
            return 300.0 if t >= pd.Timestamp("2026-11-28") else 200.0
        return 100.0
    cands, skips = ss.compute_output_signals(_hourly("蒙西", wind), WS, WE)
    by = {x["scan_key"]: x["evidence"] for x in cands}
    assert by["wind_strongest_week_ytd"]["rank"] == 1
    assert by["wind_strongest_week_ytd"]["window"] == "2026-11-28..2026-12-04"
    assert by["wind_yoy_ytd"]["direction"] == "up"
    assert by["wind_yoy_ytd"]["yoy_pct"] > 10
    assert "solar_yoy_ytd" not in by and "load_yoy_ytd" not in by
    assert "solar_strongest_week_ytd" not in by
    assert all(x["kind"] == "signal" and x["asset_type"] == "market" for x in cands)


def test_low_coverage_skipped():
    def wind(t):
        return 300.0 if t.year == 2026 else 100.0
    cands, skips = ss.compute_output_signals(
        _hourly("蒙西", wind, drop_frac=0.25), WS, WE)
    assert cands == []
    assert any("coverage" in s["reason"] for s in skips)
    assert {s["scan_key"] for s in skips} >= {"wind_yoy_ytd", "load_yoy_ytd"}
