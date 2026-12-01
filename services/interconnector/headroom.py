"""Forward headroom per channel: best historical utilisation applied to the remaining year.

delivered / best_util use only delivered months of as_of's year (as_of.year = trade-data year)."""
from __future__ import annotations

import calendar
from datetime import date

import pandas as pd


def _hours(m: date) -> int:
    return calendar.monthrange(m.year, m.month)[1] * 24


def forward_headroom(channels: list[dict], chan_monthly: pd.DataFrame,
                     derate_hours: dict[str, float], as_of: date) -> list[dict]:
    cur = date(as_of.year, as_of.month, 1)
    fwd_hours = sum(_hours(date(as_of.year, m, 1)) for m in range(as_of.month, 13))
    out = []
    for ch in channels:
        name, gw = ch["name"], ch.get("gw") or 0.0
        sub = chan_monthly[chan_monthly["channel"] == name] if len(chan_monthly) else chan_monthly
        past = sub[(sub["month"] < cur) & (sub["month"].map(lambda m: m.year) == as_of.year)] if len(sub) else sub
        fwd = sub[(sub["month"] >= cur) & (sub["month"].map(lambda m: m.year) == as_of.year)] if len(sub) else sub
        delivered = float(past["vol_gwh"].sum()) if len(past) else 0.0
        contracted = float(fwd["vol_gwh"].sum()) if len(fwd) else 0.0
        derate = gw * float(derate_hours.get(name, 0.0) or 0.0)
        best = cap = rem = None
        if gw > 0 and len(past):
            best = max(float(v) / (gw * _hours(m)) for m, v in zip(past["month"], past["vol_gwh"]))
            cap = gw * fwd_hours * best
            rem = max(0.0, cap - contracted - derate)
        out.append(dict(name=name, gw=ch.get("gw"), delivered_gwh=delivered,
                        contracted_fwd_gwh=contracted, best_util=best,
                        capability_fwd_gwh=cap, derate_gwh=derate, remaining_gwh=rem))
    return out
