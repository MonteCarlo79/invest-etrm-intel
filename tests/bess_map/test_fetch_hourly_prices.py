# tests/bess_map/test_fetch_hourly_prices.py
"""RT semantics (2026-11-09; DA fallback removed 2026-12-04).

A genuine 0 ¥/MWh RT hour (东北 heating season: 黑龙江 floor is 0) is a real price
and must NOT be replaced by DA — the old `.replace(0, nan).fillna(da)` inflated
capture. A NULL RT is NOT filled with DA any more (2026-12-04, owner): the fallback silently
turned whole months of missing RT (云南 2026-11, 湖南, 福建, 江苏…) into DA-based "RT capture".
Days without a full RT series are skipped by the LP and have no capture row.
"""
from datetime import datetime

import pandas as pd

import services.bess_map.run_capture_pipeline as rcp


def _patch(monkeypatch, rows):
    df = pd.DataFrame(rows, columns=["datetime", "rt_price", "da_price"])
    monkeypatch.setattr(rcp.pd, "read_sql", lambda *a, **k: df.copy())


def test_real_zero_rt_hour_is_kept(monkeypatch):
    _patch(monkeypatch, [(datetime(2026, 1, 20, 3), 0.0, 85.0)])
    out = rcp.fetch_hourly_prices(None, "marketdata", "黑龙江")
    assert out["rt_price"].iloc[0] == 0.0


def test_null_rt_is_not_filled_with_da(monkeypatch):
    _patch(monkeypatch, [(datetime(2026, 11, 20, 3), None, 241.7)])
    out = rcp.fetch_hourly_prices(None, "marketdata", "云南")
    assert pd.isna(out["rt_price"].iloc[0])
    assert out["da_price"].iloc[0] == 241.7


def test_both_null_stays_nan(monkeypatch):
    _patch(monkeypatch, [(datetime(2026, 1, 21, 3), None, None)])
    out = rcp.fetch_hourly_prices(None, "marketdata", "黑龙江")
    assert pd.isna(out["rt_price"].iloc[0])


def test_realized_only_on_complete_rt_days():
    idx_full = pd.date_range("2026-11-20", periods=24, freq="h")
    idx_part = pd.date_range("2026-11-21", periods=24, freq="h")
    disp = pd.DataFrame({"dispatch_grid_mw": [1.0] * 48}, index=idx_full.append(idx_part))
    rt = pd.Series([100.0] * 24 + [100.0] * 12 + [None] * 12, index=idx_full.append(idx_part))
    out = rcp.realized_by_day(disp, rt)
    assert list(out.index) == [idx_full[0].date()]
    assert out.iloc[0] == 2400.0
