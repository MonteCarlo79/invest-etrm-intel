"""D-1 信息泄露回归测试:日前报价时(D-1 上午)D-1 的实时价尚未出完,D 日预测不得使用它。"""
import numpy as np
import pandas as pd
import pytest

from services.bess_map.forecast_engine import build_forecast

FUND = ["bidding_space_d1_mw", "load_d1_mw", "renewable_d1_mw"]


def _hourly(days=90, with_fund=True, seed=0):
    rng = np.random.default_rng(seed)
    idx = pd.date_range("2026-01-01", periods=days * 24, freq="h")
    h = idx.hour.to_numpy()
    base = 300 + 80 * np.sin(2 * np.pi * h / 24) + rng.normal(0, 20, len(idx))
    df = pd.DataFrame({"rt_price": base}, index=idx)
    if with_fund:
        df["bidding_space_d1_mw"] = 20000 + rng.normal(0, 1000, len(idx))
        df["load_d1_mw"] = 40000 + rng.normal(0, 2000, len(idx))
        df["renewable_d1_mw"] = 10000 + rng.normal(0, 3000, len(idx))
    return df


def _last_day(pred):
    last = pred.index.normalize().max()
    return pred[pred.index.normalize() == last].to_numpy()


@pytest.mark.parametrize("model", ["ols_rt_time_v1", "ols_fundamentals_v1"])
def test_forecast_for_day_d_ignores_d1_rt_prices(model):
    df = _hourly()
    base = _last_day(build_forecast(df, model=model))
    shocked = df.copy()
    last = shocked.index.normalize().max()
    d1 = shocked.index.normalize() == last - pd.Timedelta(days=1)
    shocked.loc[d1, "rt_price"] = 5000.0  # D-1 实时价剧变
    after = _last_day(build_forecast(shocked, model=model))
    np.testing.assert_allclose(after, base, rtol=0, atol=1e-6)


def test_fundamentals_model_without_fundamentals_matches_rt_time_model():
    df = _hourly(with_fund=False)
    a = build_forecast(df, model="ols_fundamentals_v1")
    b = build_forecast(df, model="ols_rt_time_v1")
    np.testing.assert_allclose(_last_day(a), _last_day(b), rtol=0, atol=1e-6)


@pytest.mark.parametrize("model", ["ols_rt_time_v1", "ols_fundamentals_v1"])
def test_short_history_falls_back_to_d2_same_hour(model):
    df = _hourly(days=4)
    pred = build_forecast(df, model=model)
    last = df.index.normalize().max()
    expected = df.loc[df.index.normalize() == last - pd.Timedelta(days=2), "rt_price"].to_numpy()
    np.testing.assert_allclose(_last_day(pred), expected, rtol=0, atol=1e-6)
