from datetime import date
import pandas as pd
from services.interconnector.prices import price_zone, monthly_rt_from_daily, choose_history, mtm_monthly

def _days(prov, n, p, dup=False):
    rows = [dict(report_date=date(2026, 5, d), province_cn=prov, rt_avg=p) for d in range(1, n + 1)]
    return rows + ([dict(report_date=date(2026, 5, 1), province_cn=prov, rt_avg=p + 0.1)] if dup else [])

def test_xilin_gol_priced_as_mengxi():
    assert price_zone("锡盟") == "蒙西" and price_zone("甘肃") == "甘肃"

def test_daily_units_dedupe_and_min_days():
    df = monthly_rt_from_daily(_days("上海", 12, 0.40, dup=True) + _days("浙江", 9, 0.30))
    sh = df[df.province == "上海"].iloc[0]
    assert sh.n_days == 12
    assert abs(sh.price - (0.45 + 0.40 * 11) / 12 * 1000) < 1e-6   # day 1 = mean(0.40, 0.50)
    assert "浙江" not in set(df.province)                          # 9 days < 10

def test_choose_history_prefers_more_months():
    daily = pd.DataFrame(dict(province=["浙江"] * 20, month=pd.date_range("2025-01-01", periods=20, freq="MS").date, price=300.0, n_days=25))
    hourly = pd.DataFrame(dict(province=["浙江"] * 6, month=pd.date_range("2026-05-01", periods=6, freq="MS").date, price=310.0, n_days=30))
    out = choose_history(daily, hourly)
    assert set(out.source) == {"spot_daily"} and len(out) == 20

def test_mtm_monthly_kwh_to_mwh_and_band():
    rows = [dict(province="上海", product=p, curve_date=date(2026, 4, 19), delivery_date=date(2026, 12, d), price_cny_kwh=v)
            for p, v in (("spot_base", 0.40), ("spot_m10", 0.36), ("spot_p10", 0.44)) for d in (1, 2)]
    r = mtm_monthly(rows).iloc[0]
    assert (r.base, r.low, r.high) == (400.0, 360.0, 440.0) and r.curve_date == date(2026, 4, 19)


def test_hourly_loader_filters_sentinel_prices(monkeypatch):
    import services.interconnector.prices as pr
    seen = {}
    def fake(sql, engine, params=None):
        seen["sql"], seen["params"] = " ".join(str(sql).split()), params
        return pd.DataFrame(columns=["province", "month", "price", "n_hours"])
    monkeypatch.setattr(pr.pd, "read_sql", fake)
    pr.load_hourly_rt_monthly(object())
    assert "rt_price BETWEEN :lo AND :hi" in seen["sql"]
    assert seen["params"] == {"lo": -1000.0, "hi": 10000.0}


def test_psycopg2_url_pins_the_installed_driver():
    # SQLAlchemy 2.1 maps plain postgresql:// to psycopg (v3); the images ship psycopg2 only
    from services.interconnector.prices import psycopg2_url
    assert psycopg2_url("postgresql://u:p@h:5432/db") == "postgresql+psycopg2://u:p@h:5432/db"
    assert psycopg2_url("postgres://u@h/db") == "postgresql+psycopg2://u@h/db"
    assert psycopg2_url("postgresql+psycopg://u@h/db") == "postgresql+psycopg2://u@h/db"
    assert psycopg2_url("postgresql+psycopg2://u@h/db") == "postgresql+psycopg2://u@h/db"
