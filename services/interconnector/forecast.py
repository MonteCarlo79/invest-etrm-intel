"""Province monthly forecasts, horizons, corridor basis/spread with empirical P10/P50/P90 bands (元/MWh).

Pure functions — no DB, no UI. History: province, month, price. MtM: province, month, base, low, high, curve_date.
Missing data is labelled, never interpolated: 无预测 / 无基差 / 样本不足.
"""
from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from libs.curves.curve import CURVE_COLUMNS, reference_curve
from services.interconnector.prices import price_zone

MIN_BAND_N = 6


def _month(v) -> date:
    ts = pd.Timestamp(v)
    return date(ts.year, ts.month, 1)


def _prov_series(history: pd.DataFrame, province: str) -> dict[date, float]:
    """month -> price for one province (NaN prices dropped)."""
    if history is None or history.empty:
        return {}
    h = history[history["province"] == province].dropna(subset=["price"])
    return {_month(m): float(p) for m, p in zip(h["month"], h["price"])}


def _expect(series: dict[date, float], m: date, lookback_years: int) -> float | None:
    vals = [p for k, p in series.items()
            if k.month == m.month and m.year - lookback_years <= k.year < m.year]
    return float(np.mean(vals)) if vals else None


def seasonal(history: pd.DataFrame, province: str, months: list[date],
             lookback_years: int = 2) -> pd.DataFrame:
    s = _prov_series(history, province)
    rows = []
    for m in months:
        e = _expect(s, _month(m), lookback_years)
        if e is not None:
            rows.append([province, _month(m), "base", e, "spot_seasonal"])
    return pd.DataFrame(rows, columns=CURVE_COLUMNS)


def province_curve(history: pd.DataFrame, mtm: pd.DataFrame, province: str,
                   months: list[date]) -> pd.DataFrame:
    want = {_month(m) for m in months}
    manual = pd.DataFrame(columns=CURVE_COLUMNS)
    if mtm is not None and not mtm.empty:
        sub = mtm[(mtm["province"] == province)].dropna(subset=["base"])
        rows = [[province, _month(m), "base", float(b), "manual"]
                for m, b in zip(sub["month"], sub["base"]) if _month(m) in want]
        if rows:
            manual = pd.DataFrame(rows, columns=CURVE_COLUMNS)
    return reference_curve(manual, seasonal(history, province, months))


def _resid_by_month(history: pd.DataFrame, province: str, lookback_years: int = 2) -> dict[date, float]:
    s = _prov_series(history, province)
    out = {}
    for m in sorted(s):
        e = _expect(s, m, lookback_years)
        if e is not None:
            out[m] = s[m] - e
    return out


def residuals(history: pd.DataFrame, province: str) -> list[float]:
    """actual − seasonal expectation for every historical month that has one."""
    return list(_resid_by_month(history, province).values())


def _add_months(m: date, k: int) -> date:
    n = m.month - 1 + k
    return date(m.year + n // 12, n % 12 + 1, 1)


def horizons(as_of: date) -> dict[str, list[date]]:
    cur = date(as_of.year, as_of.month, 1)
    return {
        "next_month": [_add_months(cur, 1)],
        "boy": [date(as_of.year, mm, 1) for mm in range(as_of.month, 13)],
        "next_year": [date(as_of.year + 1, mm, 1) for mm in range(1, 13)],
    }


def horizon_value(curve: pd.DataFrame, months: list[date]) -> float | None:
    if curve is None or curve.empty:
        return None
    want = {_month(m) for m in months}
    c = curve[curve["tou_block"] == "base"]
    vals = [float(p) for m, p in zip(c["delivery_month"], c["price_cny_mwh"])
            if _month(m) in want and pd.notna(p)]
    return float(np.mean(vals)) if vals else None


def band(p50: float | None, devs: list[float], min_n: int = MIN_BAND_N) -> dict:
    devs = [float(d) for d in devs if pd.notna(d)]
    out = {"p10": None, "p50": p50, "p90": None, "n": len(devs), "label": ""}
    if p50 is None:
        out["label"] = "无预测"
    elif len(devs) < min_n:
        out["label"] = "样本不足"
    else:
        q10, q90 = np.quantile(devs, [0.1, 0.9])
        out["p10"], out["p90"] = p50 + float(q10), p50 + float(q90)
    return out


def corridor_basis(corr: pd.DataFrame, recv_history: pd.DataFrame) -> dict:
    """Basis = volume-weighted mean of (landed − receiving RT) over overlap months.
    devs are each month's basis minus that mean, so they can be added to a p50 that already includes it."""
    rt = {}
    if recv_history is not None and not recv_history.empty:
        h = recv_history.dropna(subset=["price"])
        rt = {_month(m): float(p) for m, p in zip(h["month"], h["price"])}
    pts = []
    if corr is not None and not corr.empty:
        for m, land, vol in zip(corr["month"], corr["land"], corr["vol_gwh"]):
            mm = _month(m)
            if pd.notna(land) and mm in rt:
                pts.append((float(land) - rt[mm], float(vol) if pd.notna(vol) else 0.0))
    if not pts:
        return {"basis": None, "devs": [], "n": 0}
    b = np.array([p[0] for p in pts]); w = np.array([p[1] for p in pts])
    basis = float(np.average(b, weights=w)) if w.sum() > 0 else float(b.mean())
    return {"basis": basis, "devs": [float(x - basis) for x in b], "n": len(pts)}


def _fee(sub: pd.DataFrame) -> float | None:
    if sub.empty:
        return None
    s = sub.dropna(subset=["fee"])
    w = pd.to_numeric(s["vol_gwh"], errors="coerce").fillna(0.0)
    if s.empty or w.sum() <= 0:
        return None
    return float((s["fee"].astype(float) * w).sum() / w.sum())


def corridor_outlook(send: str, recv: str, as_of: date, history: pd.DataFrame,
                     mtm: pd.DataFrame, corr: pd.DataFrame) -> dict:
    sz, rz = price_zone(send), price_zone(recv)
    hz = horizons(as_of)
    all_months = sorted({m for ms in hz.values() for m in ms})
    recv_curve = province_curve(history, mtm, rz, all_months)
    send_curve = province_curve(history, mtm, sz, all_months)
    r_res, s_res = _resid_by_month(history, rz), _resid_by_month(history, sz)
    r_devs, s_devs = list(r_res.values()), list(s_res.values())
    spread_devs = [r_res[m] - s_res[m] for m in r_res if m in s_res]

    sub = corr[(corr["send"] == send) & (corr["recv"] == recv)] if corr is not None and not corr.empty else pd.DataFrame(columns=["month", "land", "vol_gwh", "fee"])
    fee = _fee(sub)
    recv_hist = history[history["province"] == rz] if history is not None and not history.empty else history
    basis = corridor_basis(sub, recv_hist)

    out = {}
    for key, months in hz.items():
        rp, sp = horizon_value(recv_curve, months), horizon_value(send_curve, months)
        if basis["basis"] is None:
            landed = {"p10": None, "p50": rp, "p90": None, "n": 0, "label": "无基差"}
        else:
            landed = band(None if rp is None else rp + basis["basis"],
                          [r + b for r in r_devs for b in basis["devs"]])
        spread_p50 = None if rp is None or sp is None else rp - sp - (fee or 0.0)
        out[key] = {"recv": band(rp, r_devs), "send": band(sp, s_devs), "landed": landed,
                    "spread": band(spread_p50, spread_devs), "fee": fee}
    return out
