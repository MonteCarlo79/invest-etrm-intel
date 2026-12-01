from datetime import date

import pytest

from services.interconnector.monthly import spread_months, corridor_monthly, channel_monthly, matrix_cells

T = dict(send_anchor="甘肃", recv_province="上海", send_raw="甘肃风光", channel_1="祁韶", channel_2="宜华",
         channel_3=None, month_start=date(2026, 1, 1), month_end=date(2026, 3, 31),
         vol_post_mwh=3000.0, send_price=250.0, land_price=380.0, channel_fee=60.0)


def test_spread_months_even_split():
    assert spread_months(T) == [(date(2026, 1, 1), 1/3), (date(2026, 2, 1), 1/3), (date(2026, 3, 1), 1/3)]


def test_spread_months_null_or_inverted_end_is_single_month():
    assert spread_months(dict(T, month_end=None)) == [(date(2026, 1, 1), 1.0)]
    assert spread_months(dict(T, month_end=date(2025, 12, 31))) == [(date(2026, 1, 1), 1.0)]


def test_corridor_monthly_splits_volume_and_keeps_prices():
    df = corridor_monthly([T])
    assert len(df) == 3 and abs(df.vol_gwh.sum() - 3.0) < 1e-9
    assert (df.land == 380.0).all() and (df.fee == 60.0).all()


def test_channel_monthly_counts_full_volume_on_each_channel():
    df = channel_monthly([T])
    assert set(df.channel) == {"祁韶", "宜华"}
    assert abs(df[df.channel == "宜华"].vol_gwh.sum() - 3.0) < 1e-9


def test_empty_trades():
    assert corridor_monthly([]).empty and channel_monthly([]).empty and matrix_cells([]) == []


def test_matrix_cells_nan_safe_vwap_and_channels():
    nan = float("nan")
    t2 = dict(T, month_end=None, vol_post_mwh=1000.0, land_price=nan, send_price=nan,
              channel_fee=nan, channel_1=nan, channel_2="天中", send_raw="甘肃光伏")
    (c,) = matrix_cells([T, t2])
    assert (c["send"], c["recv"]) == ("甘肃", "上海")
    assert abs(c["vol_gwh"] - 4.0) < 1e-9
    assert c["land"] == 380.0 and c["sendp"] == 250.0 and c["fee"] == 60.0  # unpriced row excluded
    assert c["channels"] == ["天中", "宜华", "祁韶"]
    assert c["send_raws"] == ["甘肃光伏", "甘肃风光"]


def test_trade_window_same_year_and_rollover():
    import pandas as pd
    from services.interconnector.monthly import trade_window
    t = [dict(month_start=date(2026, 3, 1)), dict(month_start=pd.Timestamp("2026-11-01"))]
    w = trade_window(t, date(2026, 12, 15))
    assert w == dict(year=2026, last_month=date(2026, 11, 1), as_of=date(2026, 12, 15),
                     delivered_before=date(2026, 12, 1))
    w = trade_window(t, date(2027, 1, 5))           # data still 2026-only
    assert w == dict(year=2026, last_month=date(2026, 11, 1), as_of=date(2026, 12, 1),
                     delivered_before=date(2027, 1, 1))


def test_trade_window_ignores_early_uploaded_future_year():
    # 2027 年度 contracts uploaded in Dec 2026 must not flip the data year to 2027
    from services.interconnector.monthly import trade_window
    t = [dict(month_start=date(2026, 11, 1)), dict(month_start=date(2027, 1, 1))]
    w = trade_window(t, date(2026, 12, 1))
    assert w == dict(year=2026, last_month=date(2026, 11, 1), as_of=date(2026, 12, 1),
                     delivered_before=date(2026, 12, 1))
