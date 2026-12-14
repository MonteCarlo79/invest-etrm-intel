# -*- coding: utf-8 -*-
"""Tests for the daily contract-position helper (position.py)."""
from __future__ import annotations

import pandas as pd
import pytest

from services.wind_settlement.position import daily_position, month_summary


def _frame(day, metered, contract, rt, fee):
    n = len(metered)
    return pd.DataFrame({
        "datetime": pd.date_range(day, periods=n, freq="15min"),
        "metered_mwh": metered, "contract_mwh": contract,
        "rt_nodal_price": rt, "energy_fee": fee,
    })


def test_position_band_and_cfd_identity():
    over = _frame("2026-08-01", [10, 10], [13, 13], [200, 400], [2600, 5200])    # 130 %
    inband = _frame("2026-08-02", [10, 10], [10, 10], [300, 300], [3000, 3000])  # 100 %
    under = _frame("2026-08-03", [10, 10], [5, 5], [300, 300], [3000, 3000])     # 50 %
    d = daily_position(pd.concat([over, inband, under])).set_index("date")
    assert d["position_pct"].round(1).tolist() == [130.0, 100.0, 50.0]
    assert d["status"].tolist() == ["超签", "区间内", "欠签"]
    day1 = d.iloc[0]
    # capture = Σ(m×rt)/Σm = (2000+4000)/20 = 300 ; RT avg = 300 -> equal
    assert day1["capture_price"] == pytest.approx(300.0)
    assert day1["cfd_value_cny"] == pytest.approx(7800 - 6000)


def test_capture_below_rt_average_when_output_skews_to_low_prices():
    f = _frame("2026-08-01", [30, 10], [20, 20], [100, 500], [0, 0])
    r = daily_position(f).iloc[0]
    assert r["capture_price"] == pytest.approx((3000 + 5000) / 40)  # 200
    assert r["rt_avg"] == pytest.approx(300.0)
    assert r["capture_vs_rt"] == pytest.approx(-100.0)


def test_zero_metered_day_has_no_position_and_empty_frame_is_safe():
    z = daily_position(_frame("2026-08-01", [0, 0], [5, 5], [100, 100], [0, 0])).iloc[0]
    assert pd.isna(z["position_pct"]) and z["status"] == "无计量"
    assert daily_position(pd.DataFrame(columns=["datetime", "metered_mwh", "contract_mwh",
                                                "rt_nodal_price", "energy_fee"])).empty


def test_month_summary_is_volume_weighted():
    f = pd.concat([_frame("2026-08-01", [10], [20], [100], [1000]),
                   _frame("2026-08-02", [90], [90], [100], [9000])])
    s = month_summary(daily_position(f))
    assert s["position_pct"] == pytest.approx(110.0)  # 110/100, not mean(200 %, 100 %)
    assert s["over_days"] == 1 and s["days"] == 2
