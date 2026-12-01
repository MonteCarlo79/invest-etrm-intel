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


# ---- fix round 1: arithmetic pins with non-zero residuals ----
import numpy as np

CORR_COLS = ["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"]


def _rows(prov, pairs):
    return pd.DataFrame(dict(province=prov, month=[p[0] for p in pairs], price=[p[1] for p in pairs]))


def test_band_known_quantiles():
    devs = [float(x) for x in range(10)]
    b = fc.band(100.0, devs)
    q10, q90 = np.quantile(devs, [0.1, 0.9])
    assert b["p10"] == 100.0 + q10 and b["p90"] == 100.0 + q90 and b["n"] == 10 and b["label"] == ""


def test_basis_plain_mean_centred_devs():
    rt = _rows("上海", [(date(2026, m, 1), 400.0) for m in (1, 2, 3)])
    corr = pd.DataFrame(dict(send="甘肃", recv="上海", month=[date(2026, m, 1) for m in (1, 2, 3)],
                             vol_gwh=[100.0, 1.0, 1.0], land=[400.0, 460.0, 460.0], sendp=200.0, fee=60.0))
    b = fc.corridor_basis(corr, rt)
    assert b["basis"] == 40.0 and b["n"] == 3 and b["devs"] == [-40.0, 20.0, 20.0]


# A: 2024 flat 100, 2025 Jan..Jun resid +10,-10,+20,-20,+30,-30
A = pd.concat([_rows("甘肃", [(date(2024, m, 1), 100.0) for m in range(1, 13)]),
               _rows("甘肃", [(date(2025, m, 1), 100.0 + r) for m, r in zip(range(1, 7), [10, -10, 20, -20, 30, -30])])])
# B: 2024 flat 50, 2025 Jan..Jun resid +5 each, plus Jul resid +100 (unpaired)
B = pd.concat([_rows("上海", [(date(2024, m, 1), 50.0) for m in range(1, 13)]),
               _rows("上海", [(date(2025, m, 1), 55.0) for m in range(1, 7)] + [(date(2025, 7, 1), 150.0)])])


def test_spread_residuals_paired_by_month():
    assert fc.residuals(A, "甘肃") == [10.0, -10.0, 20.0, -20.0, 30.0, -30.0]
    out = fc.corridor_outlook("上海", "甘肃", date(2025, 12, 1), pd.concat([A, B]), EMPTY_MTM,
                              pd.DataFrame(columns=CORR_COLS))
    sp = out["next_month"]["spread"]          # recv 甘肃 (105) − send 上海 (52.5), fee 0
    devs = [10 - 5, -10 - 5, 20 - 5, -20 - 5, 30 - 5, -30 - 5]
    q10, q90 = np.quantile(devs, [0.1, 0.9])
    assert sp["p50"] == 52.5 and sp["n"] == 6
    assert sp["p10"] == 52.5 + q10 and sp["p90"] == 52.5 + q90


def test_landed_n_is_recv_residual_count_and_top_level_basis():
    h = pd.concat([A, B])
    corr = pd.DataFrame(dict(send="上海", recv="甘肃", month=[date(2025, 1, 1), date(2025, 2, 1)],
                             vol_gwh=[1.0, 1.0], land=[130.0, 110.0], sendp=50.0, fee=10.0))
    out = fc.corridor_outlook("上海", "甘肃", date(2025, 12, 1), h, EMPTY_MTM, corr)
    assert out["basis"] == 20.0 and out["basis_n"] == 2       # (130−110 + 110−90) / 2
    ld = out["next_month"]["landed"]
    assert ld["n"] == len(fc.residuals(h, "甘肃")) == 6 and ld["p50"] == 105.0 + 20.0 and ld["label"] == ""


def test_mtm_does_not_reach_next_year():
    mtm = pd.DataFrame(dict(province=["上海"], month=[date(2027, 3, 1)], base=[9999.0], low=[0.0], high=[0.0],
                            curve_date=[date(2026, 11, 1)]))
    corr = pd.DataFrame(columns=CORR_COLS)
    a = fc.corridor_outlook("甘肃", "上海", date(2026, 12, 1), H, EMPTY_MTM, corr)
    b = fc.corridor_outlook("甘肃", "上海", date(2026, 12, 1), H, mtm, corr)
    assert a["next_year"]["recv"]["p50"] == b["next_year"]["recv"]["p50"]


def test_horizons_january_as_of():
    h = fc.horizons(date(2027, 1, 15))
    assert h["next_month"] == [date(2027, 2, 1)] and len(h["boy"]) == 12 and h["boy"][0] == date(2027, 1, 1)


def test_fee_volume_weighted():
    corr = pd.DataFrame(dict(send="甘肃", recv="上海", month=[date(2026, 1, 1), date(2026, 2, 1), date(2026, 3, 1)],
                             vol_gwh=[100.0, 1.0, 5.0], land=float("nan"), sendp=200.0, fee=[60.0, 120.0, float("nan")]))
    out = fc.corridor_outlook("甘肃", "上海", date(2026, 12, 1), H, EMPTY_MTM, corr)
    assert out["next_month"]["fee"] == (60.0 * 100 + 120.0 * 1) / 101


def test_partial_coverage_label():
    assert fc.band(300.0, [1.0] * 6, covered=6, requested=12)["label"] == "部分覆盖 6/12"
    assert fc.band(300.0, [1.0] * 2, covered=6, requested=12)["label"] == "样本不足"
    assert fc.band(None, [1.0] * 6, covered=0, requested=12)["label"] == "无预测"
    # history only Jan..Jun of 2023 and 2024 -> next_year 2025 covers 6/12 months, 6 residuals
    h = pd.concat([_rows("上海", [(date(y, m, 1), 400.0 + y - 2023 + m) for m in range(1, 7)]) for y in (2023, 2024)])
    out = fc.corridor_outlook("甘肃", "上海", date(2024, 12, 1), h, EMPTY_MTM, pd.DataFrame(columns=CORR_COLS))
    r = out["next_year"]["recv"]
    assert r["months_covered"] == 6 and r["months_requested"] == 12 and r["label"] == "部分覆盖 6/12"
