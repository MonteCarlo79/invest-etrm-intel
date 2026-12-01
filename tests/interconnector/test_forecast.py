from datetime import date
import pandas as pd
from services.interconnector import forecast as fc

def _hist(prov, start, n, base, bump=0.0):
    m = pd.date_range(start, periods=n, freq="MS")
    return pd.DataFrame(dict(province=prov, month=m.date, price=[base + bump * (i % 12) for i in range(n)]))

H = pd.concat([_hist("上海", "2024-01-01", 35, 400.0, 5.0), _hist("甘肃", "2024-01-01", 35, 200.0, 2.0)])
EMPTY_MTM = pd.DataFrame(columns=["province", "month", "base", "low", "high", "curve_date"])

def test_seasonal_same_month_prior_two_years():
    r = fc.seasonal(H, "上海", [date(2027, 3, 1)])
    assert r.price_cny_mwh.iloc[0] == 410.0 and r.source.iloc[0] == "spot_seasonal"

def test_manual_mtm_beats_seasonal():
    mtm = pd.DataFrame(dict(province=["上海"], month=[date(2026, 12, 1)], base=[450.0], low=[405.0], high=[495.0], curve_date=[date(2026, 4, 19)]))
    c = fc.province_curve(H, mtm, "上海", [date(2026, 12, 1)])
    assert c.price_cny_mwh.iloc[0] == 450.0 and c.source.iloc[0] == "manual"

def test_horizons_on_dec_first():
    h = fc.horizons(date(2026, 12, 1))
    assert h["next_month"] == [date(2027, 1, 1)] and h["boy"] == [date(2026, 12, 1)] and len(h["next_year"]) == 12

def test_band_labels():
    assert fc.band(None, [1.0] * 10)["label"] == "无预测"
    b = fc.band(300.0, [1.0, -1.0])
    assert b["label"] == "样本不足" and b["p10"] is None and b["p50"] == 300.0

def test_unpriced_sender_gives_no_spread():
    corr = pd.DataFrame(columns=["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"])
    out = fc.corridor_outlook("西藏", "上海", date(2026, 12, 1), H, EMPTY_MTM, corr)
    assert out["next_month"]["send"]["label"] == "无预测"
    assert out["next_month"]["spread"]["p50"] is None and out["next_month"]["landed"]["label"] == "无基差"

def test_xilin_gol_uses_mengxi_history():
    h2 = pd.concat([H, _hist("蒙西", "2024-01-01", 35, 250.0)])
    out = fc.corridor_outlook("锡盟", "上海", date(2026, 12, 1), h2, EMPTY_MTM, pd.DataFrame(columns=["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"]))
    assert out["next_month"]["send"]["p50"] == 250.0
