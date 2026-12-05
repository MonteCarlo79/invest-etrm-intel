# services/option_engine/scout/scans_signals.py
"""Deterministic weekly market-signal scans (no LLM).

Brief week = Saturday -> Friday (CST), the latest complete one ending
strictly before the run date. Two scan families:

- price signals (``public.spot_daily``): weekly mean RT price, DA price and
  intraday RT spread (``rt_max - rt_min``) vs the trailing 52 weekly means
  (same Sat-Fri definition); fires at <= P10 / >= P90.
- output signals (``marketdata.spot_fundamentals_hourly``): wind/solar
  strongest week YTD, and wind/solar/load YTD year-on-year +-10 %.

Candidates are ``kind="signal"``, ``asset_type="market"``; skips are
``{"province", "scan_key", "reason"}`` — a province-week with < 6 of 7 days,
short history, or < 90 % hourly coverage never yields a signal.
Percentile = share of trailing weekly means <= the week's value x 100.
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd
from sqlalchemy import text

from services.option_engine.scout.scans_trading import map_province

MIN_DAYS = 6            # of 7, for a week to count (this week or history)
MIN_HISTORY_WEEKS = 26
TRAIL_WEEKS = 52
MIN_COVERAGE = 0.90
YOY_THRESHOLD = 0.10
MIN_YTD_WEEKS = 8       # strongest-week rank is trivial with fewer weeks

_PRICE_METRICS = (("price_level_rt", "rt_avg"), ("price_level_da", "da_avg"),
                  ("intraday_spread", "spread"))
_OUTPUT_COLS = (("wind", "wind_mw", True), ("solar", "solar_mw", True),
                ("load", "load_mw", False))


def brief_week(run_date: date) -> tuple[date, date, str]:
    """(Saturday, Friday, ISO week of Friday) — latest Sat-Fri week ending
    strictly before ``run_date``."""
    end = run_date - timedelta(days=1)
    while end.weekday() != 4:
        end -= timedelta(days=1)
    iso = end.isocalendar()
    return end - timedelta(days=6), end, f"{iso[0]}-W{iso[1]:02d}"


def _window(start: date, end: date) -> str:
    return f"{start.isoformat()}..{end.isoformat()}"


def _signal(province, scan_key, evidence) -> dict:
    return {"kind": "signal", "province": province, "asset_type": "market",
            "scan_key": scan_key, "evidence": evidence}


# ── price signals ──────────────────────────────────────────────────────────

def compute_price_signals(daily: pd.DataFrame, week_start, week_end,
                          pct_lo=10, pct_hi=90) -> tuple[list[dict], list[dict]]:
    """``daily`` columns province, report_date, da_avg, rt_avg, rt_max,
    rt_min (yuan/kWh). Evidence values in yuan/MWh (x1000)."""
    cands: list[dict] = []
    skips: list[dict] = []
    if daily is None or daily.empty:
        return cands, skips
    df = daily.copy()
    df["report_date"] = pd.to_datetime(df["report_date"])
    df["spread"] = df["rt_max"] - df["rt_min"]
    df["wk"] = (df["report_date"] - pd.Timestamp(week_start)).dt.days // 7
    df = df[df["wk"] <= 0]
    window = _window(week_start, week_end)

    for prov, g in df.groupby("province", sort=True):
        g = g.drop_duplicates("report_date", keep="last")
        for scan_key, col in _PRICE_METRICS:
            valid = g[g[col].notna()]
            cnt = valid.groupby("wk")[col].agg(["count", "mean"])
            cur_n = int(cnt.loc[0, "count"]) if 0 in cnt.index else 0
            if cur_n < MIN_DAYS:
                skips.append({"province": prov, "scan_key": scan_key,
                              "reason": f"{cur_n}/7 days of data in week"})
                continue
            hist = cnt[(cnt.index >= -TRAIL_WEEKS) & (cnt.index <= -1)
                       & (cnt["count"] >= MIN_DAYS)]["mean"]
            if len(hist) < MIN_HISTORY_WEEKS:
                skips.append({"province": prov, "scan_key": scan_key,
                              "reason": f"history {len(hist)} < {MIN_HISTORY_WEEKS} weeks"})
                continue
            val = float(cnt.loc[0, "mean"])
            pct = float((hist <= val).mean() * 100)
            if pct >= pct_hi:
                direction = "high"
            elif pct <= pct_lo:
                direction = "low"
            else:
                continue
            cands.append(_signal(prov, scan_key, {
                "direction": direction,
                "week_value_yuan_mwh": round(val * 1000, 2),
                "trailing_median_yuan_mwh": round(float(hist.median()) * 1000, 2),
                "percentile": round(pct, 1),
                "n_weeks": int(len(hist)),
                "window": window,
                "days_covered": cur_n,
            }))
    return cands, skips


# ── output signals ─────────────────────────────────────────────────────────

def _hourly_frame(hourly: pd.DataFrame) -> pd.DataFrame:
    df = hourly.copy()
    ts = pd.to_datetime(df["ts_cst"])
    if getattr(ts.dt, "tz", None) is not None:
        ts = ts.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    df["hour"] = ts.dt.floor("h")
    return df


def _span(start: date, end: date, mask_ts: pd.Series, s: pd.Series):
    """(values per distinct hour in [start, end], coverage)."""
    lo, hi = pd.Timestamp(start), pd.Timestamp(end) + pd.Timedelta(days=1)
    expected = ((end - start).days + 1) * 24
    sel = s[(mask_ts >= lo) & (mask_ts < hi)].dropna()
    return sel, len(sel) / expected


def compute_output_signals(hourly: pd.DataFrame, week_start, week_end
                           ) -> tuple[list[dict], list[dict]]:
    """``hourly`` columns province, ts_cst (CST), wind_mw, solar_mw, load_mw."""
    cands: list[dict] = []
    skips: list[dict] = []
    if hourly is None or hourly.empty:
        return cands, skips
    df = _hourly_frame(hourly)
    year = week_end.year
    jan1 = date(year, 1, 1)
    try:
        ly_end = date(year - 1, week_end.month, week_end.day)
    except ValueError:                      # 29 Feb
        ly_end = date(year - 1, 2, 28)
    ly_start = date(year - 1, 1, 1)
    window = _window(week_start, week_end)

    for prov, g in df.groupby("province", sort=True):
        for name, col, with_week in _OUTPUT_COLS:
            h = g.groupby("hour")[col].mean()      # one value per hour
            hours = pd.Series(h.index, index=h.index)

            if with_week:
                key = f"{name}_strongest_week_ytd"
                cur, cov = _span(week_start, week_end, hours, h)
                if cov < MIN_COVERAGE:
                    skips.append({"province": prov, "scan_key": key,
                                  "reason": f"week hourly coverage {cov:.0%} < 90%"})
                else:
                    totals = {0: float(cur.mean() * 168)}
                    k = 1
                    while week_start - timedelta(days=7 * k) >= jan1:
                        ws = week_start - timedelta(days=7 * k)
                        v, c = _span(ws, ws + timedelta(days=6), hours, h)
                        if c >= MIN_COVERAGE:
                            totals[k] = float(v.mean() * 168)
                        k += 1
                    if len(totals) < MIN_YTD_WEEKS:
                        skips.append({"province": prov, "scan_key": key,
                                      "reason": f"only {len(totals)} complete weeks YTD < {MIN_YTD_WEEKS}"})
                    elif totals[0] >= max(totals.values()) and \
                            sum(v >= totals[0] for v in totals.values()) == 1:
                        runner = max(v for kk, v in totals.items() if kk != 0)
                        cands.append(_signal(prov, key, {
                            "rank": 1, "n_weeks": len(totals),
                            "week_total_mwh": round(totals[0], 1),
                            "runner_up_mwh": round(runner, 1),
                            "window": window, "coverage": round(cov, 3)}))

            key = f"{name}_yoy_ytd"
            cur, c1 = _span(jan1, week_end, hours, h)
            prev, c0 = _span(ly_start, ly_end, hours, h)
            if c1 < MIN_COVERAGE or c0 < MIN_COVERAGE:
                skips.append({"province": prov, "scan_key": key,
                              "reason": f"coverage {c1:.0%} this year / {c0:.0%} last year < 90%"})
                continue
            m1, m0 = float(cur.mean()), float(prev.mean())
            if m0 == 0 or not np.isfinite(m0):
                skips.append({"province": prov, "scan_key": key,
                              "reason": "last-year YTD mean is zero"})
                continue
            yoy = m1 / m0 - 1
            if abs(yoy) < YOY_THRESHOLD:
                continue
            cands.append(_signal(prov, key, {
                "direction": "up" if yoy > 0 else "down",
                "yoy_pct": round(yoy * 100, 1),
                "ytd_mean_mw": round(m1, 1), "prior_ytd_mean_mw": round(m0, 1),
                "ytd_total_mwh": round(float(cur.sum()), 1),
                "prior_ytd_total_mwh": round(float(prev.sum()), 1),
                "window": _window(jan1, week_end),
                "prior_window": _window(ly_start, ly_end),
                "coverage": round(c1, 3), "prior_coverage": round(c0, 3)}))
    return cands, skips


# ── thin readers + orchestrator ────────────────────────────────────────────

def read_spot_daily(eng, since: date) -> pd.DataFrame:
    with eng.connect() as con:
        df = pd.read_sql(text(
            "SELECT report_date, province_cn, da_avg, rt_avg, rt_max, rt_min "
            "FROM public.spot_daily WHERE report_date >= :since"),
            con, params={"since": since})
    df["province"] = df["province_cn"].map(map_province)
    return df.drop(columns="province_cn")


def read_fundamentals(eng, since: date) -> pd.DataFrame:
    with eng.connect() as con:
        df = pd.read_sql(text(
            "SELECT province, "
            "(datetime AT TIME ZONE 'Asia/Shanghai') AS ts_cst, "
            "wind_mw, solar_mw, load_mw "
            "FROM marketdata.spot_fundamentals_hourly WHERE datetime >= :since"),
            con, params={"since": since})
    df["province"] = df["province"].map(map_province)
    return df


def scan_signals(eng, run_date: date) -> tuple[list[dict], list[dict]]:
    ws, we, _ = brief_week(run_date)
    daily = read_spot_daily(eng, we - timedelta(days=400))
    hourly = read_fundamentals(eng, date(we.year - 1, 1, 1))
    c1, s1 = compute_price_signals(daily, ws, we)
    c2, s2 = compute_output_signals(hourly, ws, we)
    return c1 + c2, s1 + s2
