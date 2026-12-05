# tests/option_engine/test_scans_signals.py
"""Deterministic weekly market-signal scans — pure compute_* cores, no DB."""
from datetime import date, timedelta

import numpy as np
import pytest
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


def test_yoy_skipped_when_ytd_under_four_weeks():
    """Final review T2: a January week has < 28 days YTD → no yoy signal, a skip reason."""
    from datetime import date
    ws, we = date(2026, 1, 10), date(2026, 1, 16)

    def wind(t):
        return 300.0 if t.year == 2026 else 100.0
    cands, skips = ss.compute_output_signals(_hourly("蒙西", wind), ws, we)
    assert not any(c["scan_key"].endswith("_yoy_ytd") for c in cands)
    reasons = {s["scan_key"]: s["reason"] for s in skips}
    assert reasons["wind_yoy_ytd"] == "YTD不足4周"
    assert reasons["load_yoy_ytd"] == "YTD不足4周"


# ── Task 3: action layer ───────────────────────────────────────────────────

def _sig(prov, key, direction="low", pct=5.0, val=250.0):
    return {"kind": "signal", "province": prov, "asset_type": "market",
            "scan_key": key, "evidence": {"direction": direction,
            "week_value_yuan_mwh": val, "percentile": pct}}


def test_retail_card_uses_spot_name():
    assert "河北南网" in ss.RETAIL_PROVINCES and "冀南" not in ss.RETAIL_PROVINCES
    cards, skips = ss.compute_trading_actions(
        [_sig("河北南网", "price_level_rt")], {"河北南网": 250.0},
        {"河北南网": 300.0}, {})
    assert [(c["province"], c["asset_type"], c["scan_key"]) for c in cards] == \
        [("河北南网", "retail", "retail_spot_share")]
    ev = cards[0]["evidence"]
    assert ev["gap_yuan_mwh"] == 50.0 and ev["signal_ref"] == "price_level_rt"
    assert not skips


def test_retail_no_contract_price_skipped():
    cards, skips = ss.compute_trading_actions(
        [_sig("浙江", "price_level_rt")], {"浙江": 250.0}, {}, {})
    assert not cards and skips[0]["reason"] == "无可用合同价"


def test_retail_advice_thresholds():
    for gap, adv in ((35, "执行"), (15, "观察"), (5, "放弃")):
        cards, _ = ss.compute_trading_actions(
            [_sig("浙江", "price_level_rt")], {"浙江": 300.0 - gap}, {"浙江": 300.0}, {})
        assert cards[0]["evidence"]["advice"] == adv


def test_retail_rt_above_contract_skipped():
    cards, skips = ss.compute_trading_actions(
        [_sig("浙江", "price_level_rt")], {"浙江": 320.0}, {"浙江": 300.0}, {})
    assert not cards and skips[0]["reason"] == "现货未低于合同价"


def test_bess_spread_card_needs_fleet():
    sigs = [_sig("山东", "intraday_spread", "high", 95.0, 400.0)]
    cards, skips = ss.compute_trading_actions(sigs, {}, {}, {"山东": 200.0})
    assert cards[0]["asset_type"] == "bess" and cards[0]["evidence"]["advice"] == "执行"
    assert cards[0]["evidence"]["fleet_mw"] == 200.0
    cards, skips = ss.compute_trading_actions(sigs, {}, {}, {})
    assert not cards and skips
    low = [_sig("山东", "intraday_spread", "low", 5.0, 100.0)]
    cards, _ = ss.compute_trading_actions(low, {}, {}, {"山东": 50.0})
    assert cards[0]["evidence"]["advice"] == "观察"


def test_no_book_no_trading_card():
    cards, skips = ss.compute_trading_actions(
        [_sig("云南", "price_level_rt"), _sig("云南", "price_level_rt", "high", 95.0)],
        {"云南": 100.0}, {"云南": 300.0}, {})
    assert cards == [] and skips == []


def test_weekly_rt_from_daily_needs_six_days():
    d = _daily("浙江", 2, cur_rt=0.4)
    assert ss.weekly_rt_from_daily(d, WS, WE)["浙江"] == pytest.approx(400.0)
    d5 = _daily("浙江", 2, cur_days=5, cur_rt=0.4)
    assert ss.weekly_rt_from_daily(d5, WS, WE) == {}


class _Eng:
    def __init__(self, *results):
        self.results, self.calls = list(results), []

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, q, params=None):
        self.calls.append((str(q), params))
        rows = self.results.pop(0)
        return type("R", (), {"fetchall": lambda s: rows})()


def test_read_bess_fleet_dedups_by_name():
    eng = _Eng([("A 站", "山东", 100), ("B", "内蒙古（蒙西）", 50)],
               [("a站", "山东", 100), ("C", "山东", 20)])
    out = ss.read_bess_fleet(eng)
    assert out == {"山东": 120.0, ss.map_province("内蒙古（蒙西）"): 50.0}


def test_read_retail_contract_price_weighted_and_aliased():
    eng = _Eng([("冀南", 300, 100), ("冀南", 400, 300), ("浙江", None, 5)])
    out = ss.read_retail_contract_price(eng, WE)
    assert out == {"河北南网": 375.0}
    assert eng.calls[0][1] == {"we": WE}


def test_read_fundamentals_reads_stored_cst_clock_via_utc(monkeypatch):
    sqls = []

    class _Con:
        def __enter__(self): return self
        def __exit__(self, *a): return False

    class _E:
        def connect(self): return _Con()

    def fake(sql, con, params=None):
        sqls.append(str(sql))
        return pd.DataFrame({"province": ["山东"], "ts_cst": [pd.Timestamp("2026-06-01 12:00")]})

    monkeypatch.setattr(ss.pd, "read_sql", fake)
    ss.read_fundamentals(_E(), date(2026, 1, 1))
    assert "AT TIME ZONE 'UTC'" in sqls[0] and "Asia/Shanghai" not in sqls[0]
