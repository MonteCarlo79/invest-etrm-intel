"""Province monthly forecasts, horizons, corridor basis/spread with empirical P10/P50/P90 bands (元/MWh).

Pure functions — no DB, no UI. History: province, month, price. MtM: province, month, base, low, high, curve_date.
Missing data is labelled, never interpolated: 无预测 / 无基差 / 样本不足 / 单年 (seasonal value from one prior year).
"""
from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from libs.curves.curve import CURVE_COLUMNS, reference_curve
from services.interconnector.prices import price_zone

MIN_BAND_N = 6
MIN_BASIS_N = 3
MIN_DEPTH = 2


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


def seasonal_depth(history: pd.DataFrame, province: str, months: list[date],
                   lookback_years: int = 2) -> dict[date, int]:
    """month -> number of prior-year observations behind its seasonal value (0 = none)."""
    s = _prov_series(history, province)
    return {_month(m): sum(1 for k in s if k.month == _month(m).month
                           and _month(m).year - lookback_years <= k.year < _month(m).year)
            for m in months}


def _single_year(curve: pd.DataFrame, depth: dict[date, int], months: list[date]) -> bool:
    """True when any covered month's value is spot_seasonal resting on < MIN_DEPTH prior years
    (景融 MtM months never count)."""
    if curve is None or curve.empty:
        return False
    want = {_month(m) for m in months}
    c = curve[(curve["tou_block"] == "base") & curve["price_cny_mwh"].notna()
              & (curve["source"] == "spot_seasonal")]
    return any(depth.get(_month(m), 0) < MIN_DEPTH for m in c["delivery_month"] if _month(m) in want)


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


def _covered(curve: pd.DataFrame, months: list[date]) -> set[date]:
    """Requested months that have a base price on the curve."""
    if curve is None or curve.empty:
        return set()
    c = curve[(curve["tou_block"] == "base") & curve["price_cny_mwh"].notna()]
    return {_month(m) for m in c["delivery_month"]} & {_month(x) for x in months}


def horizon_value(curve: pd.DataFrame, months: list[date]) -> float | None:
    if curve is None or curve.empty:
        return None
    want = {_month(m) for m in months}
    c = curve[curve["tou_block"] == "base"]
    vals = [float(p) for m, p in zip(c["delivery_month"], c["price_cny_mwh"])
            if _month(m) in want and pd.notna(p)]
    return float(np.mean(vals)) if vals else None


def band(p50: float | None, devs: list[float], min_n: int = MIN_BAND_N,
         covered: int | None = None, requested: int | None = None, n: int | None = None,
         single_year: bool = False, basis_n: int | None = None) -> dict:
    """Empirical band around p50. `n` overrides the sample count used for the min_n gate
    (landed: receiving-residual count). Label precedence:
    无预测 > 样本不足 > 基差样本少 n=k (basis_n < MIN_BASIS_N) > 部分覆盖 k/N > 单年 > ""."""
    devs = [float(d) for d in devs if pd.notna(d)]
    n_eff = len(devs) if n is None else n
    out = {"p10": None, "p50": p50, "p90": None, "n": n_eff, "label": "",
           "months_covered": covered, "months_requested": requested}
    if p50 is None:
        out["label"] = "无预测"
        return out
    if n_eff < min_n or not devs:
        out["label"] = "样本不足"
        return out
    q10, q90 = np.quantile(devs, [0.1, 0.9])
    out["p10"], out["p90"] = p50 + float(q10), p50 + float(q90)
    if basis_n is not None and basis_n < MIN_BASIS_N:
        out["label"] = f"基差样本少 n={basis_n}"
    elif covered is not None and requested is not None and covered < requested:
        out["label"] = f"部分覆盖 {covered}/{requested}"
    elif single_year:
        out["label"] = "单年"
    return out


def corridor_basis(corr: pd.DataFrame, recv_history: pd.DataFrame) -> dict:
    """Basis = plain mean over overlap months of (landed VWAP − receiving RT).
    devs are each month's basis minus that mean, so they can be added to a p50 that already includes it."""
    rt = {}
    if recv_history is not None and not recv_history.empty:
        h = recv_history.dropna(subset=["price"])
        rt = {_month(m): float(p) for m, p in zip(h["month"], h["price"])}
    pts = []
    if corr is not None and not corr.empty:
        for m, land in zip(corr["month"], corr["land"]):
            mm = _month(m)
            if pd.notna(land) and mm in rt:
                pts.append(float(land) - rt[mm])
    if not pts:
        return {"basis": None, "devs": [], "n": 0}
    basis = float(np.mean(pts))
    return {"basis": basis, "devs": [x - basis for x in pts], "n": len(pts)}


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
    near = sorted(set(hz["next_month"]) | set(hz["boy"]))
    # 景融 MtM only for next month / balance of year; next year is seasonal-only
    curves = {
        "near": (province_curve(history, mtm, rz, near), province_curve(history, mtm, sz, near)),
        "next_year": (province_curve(history, None, rz, hz["next_year"]),
                      province_curve(history, None, sz, hz["next_year"])),
    }
    r_res, s_res = _resid_by_month(history, rz), _resid_by_month(history, sz)
    r_devs, s_devs = list(r_res.values()), list(s_res.values())
    spread_devs = [r_res[m] - s_res[m] for m in r_res if m in s_res]

    if corr is not None and not corr.empty:
        sub = corr[(corr["send"] == send) & (corr["recv"] == recv)]
    else:
        sub = pd.DataFrame(columns=["month", "land", "vol_gwh", "fee"])
    fee = _fee(sub)
    recv_hist = history[history["province"] == rz] if history is not None and not history.empty else history
    basis = corridor_basis(sub, recv_hist)

    out = {"basis": basis["basis"], "basis_n": basis["n"]}
    for key, months in hz.items():
        recv_curve, send_curve = curves["next_year" if key == "next_year" else "near"]
        req = len(months)
        rcov, scov = _covered(recv_curve, months), _covered(send_curve, months)
        rc, sc, both = len(rcov), len(scov), len(rcov & scov)
        rp, sp = horizon_value(recv_curve, months), horizon_value(send_curve, months)
        r1 = _single_year(recv_curve, seasonal_depth(history, rz, months), months)
        s1 = _single_year(send_curve, seasonal_depth(history, sz, months), months)
        if basis["basis"] is None:
            landed = {"p10": None, "p50": rp, "p90": None, "n": len(r_devs), "label": "无基差",
                      "months_covered": rc, "months_requested": req}
        else:
            landed = band(None if rp is None else rp + basis["basis"],
                          [r + b for r in r_devs for b in basis["devs"]],
                          covered=rc, requested=req, n=len(r_devs), single_year=r1, basis_n=basis["n"])
        spread_p50 = None if rp is None or sp is None else rp - sp - (fee or 0.0)
        spread = band(spread_p50, spread_devs, covered=both, requested=req, single_year=r1 or s1)
        if fee is None and spread_p50 is not None:   # spread computed with fee 0
            spread["label"] = " · ".join(x for x in (spread["label"], "无通道费") if x)
        out[key] = {"recv": band(rp, r_devs, covered=rc, requested=req, single_year=r1),
                    "send": band(sp, s_devs, covered=sc, requested=req, single_year=s1),
                    "landed": landed,
                    "spread": spread,
                    "fee": fee}
    return out
