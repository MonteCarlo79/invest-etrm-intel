# services/interconnector/monthly.py
"""Monthly corridor/channel series for the interconnector tab. Pure functions over trade dicts — no DB.

Multi-month trades (month_start..month_end) are spread evenly across their months.
NaN-safe like data.aggregate_flows: pandas reads turn NULL into NaN, treated as missing.
"""
from __future__ import annotations

from datetime import date

import pandas as pd

_CH_KEYS = ("channel_1", "channel_2", "channel_3")


def _first_of_month(d) -> date:
    return date(d.year, d.month, 1)


def _vol(r: dict) -> float:
    return r["vol_post_mwh"] if pd.notna(r["vol_post_mwh"]) else 0.0


def _channels(r: dict) -> set[str]:
    return {r[k] for k in _CH_KEYS if isinstance(r.get(k), str) and r[k]}


def spread_months(trade: dict) -> list[tuple[date, float]]:
    """(month, share) pairs, shares sum to 1. Null/inverted month_end -> single month."""
    start = _first_of_month(trade["month_start"])
    end_raw = trade.get("month_end")
    end = _first_of_month(end_raw) if pd.notna(end_raw) else start
    if end <= start:
        return [(start, 1.0)]
    n = (end.year - start.year) * 12 + end.month - start.month + 1
    months = [date(start.year + (start.month - 1 + i) // 12, (start.month - 1 + i) % 12 + 1, 1) for i in range(n)]
    return [(m, 1 / n) for m in months]


def corridor_monthly(trades: list[dict]) -> pd.DataFrame:
    """send, recv, month, vol_gwh, land, sendp, fee — VWAPs over priced volume (NaN when none)."""
    cols = ["send", "recv", "month", "vol_gwh", "land", "sendp", "fee"]
    agg: dict[tuple, dict] = {}
    for r in trades:
        for m, share in spread_months(r):
            vol = _vol(r) * share
            a = agg.setdefault((r["send_anchor"], r["recv_province"], m),
                               dict(vol=0.0, **{k: [0.0, 0.0] for k in ("land", "sendp", "fee")}))
            a["vol"] += vol
            for key, col in (("land", "land_price"), ("sendp", "send_price"), ("fee", "channel_fee")):
                if pd.notna(r[col]) and vol:
                    a[key][0] += r[col] * vol; a[key][1] += vol
    rows = [dict(send=s, recv=v, month=m, vol_gwh=a["vol"] / 1000,
                 **{k: (a[k][0] / a[k][1] if a[k][1] else float("nan")) for k in ("land", "sendp", "fee")})
            for (s, v, m), a in agg.items()]
    return pd.DataFrame(rows, columns=cols).sort_values(["send", "recv", "month"], ignore_index=True)


def channel_monthly(trades: list[dict]) -> pd.DataFrame:
    """channel, month, vol_gwh — a trade counts in full on each of its channel_1/2/3."""
    agg: dict[tuple, float] = {}
    for r in trades:
        chans = _channels(r)
        for m, share in spread_months(r):
            for ch in chans:
                agg[(ch, m)] = agg.get((ch, m), 0.0) + _vol(r) * share / 1000
    rows = [dict(channel=ch, month=m, vol_gwh=v) for (ch, m), v in agg.items()]
    return pd.DataFrame(rows, columns=["channel", "month", "vol_gwh"]).sort_values(
        ["channel", "month"], ignore_index=True)


def matrix_cells(trades: list[dict]) -> list[dict]:
    """YTD totals per (send, recv) pair; prices are VWAPs (None when no priced volume)."""
    agg: dict[tuple, dict] = {}
    for r in trades:
        a = agg.setdefault((r["send_anchor"], r["recv_province"]),
                           dict(vol=0.0, land=[0.0, 0.0], sendp=[0.0, 0.0], fee=[0.0, 0.0],
                                send_raws=set(), channels=set()))
        vol = _vol(r)
        a["vol"] += vol
        for key, col in (("land", "land_price"), ("sendp", "send_price"), ("fee", "channel_fee")):
            if pd.notna(r[col]) and vol:
                a[key][0] += r[col] * vol; a[key][1] += vol
        if isinstance(r.get("send_raw"), str):
            a["send_raws"].add(r["send_raw"])
        a["channels"] |= _channels(r)
    return [dict(send=s, recv=v, vol_gwh=a["vol"] / 1000,
                 **{k: (a[k][0] / a[k][1] if a[k][1] else None) for k in ("land", "sendp", "fee")},
                 send_raws=sorted(a["send_raws"]), channels=sorted(a["channels"]))
            for (s, v), a in agg.items()]


def trade_window(trades: list[dict], today: date) -> dict:
    """Trade-data calendar so stats don't go empty at year rollover.

    year = latest data year not after today (2027 年度 contracts uploaded in Dec 2026 must not
    flip the cockpit to 2027); last_month = latest month_start within that year; as_of (headroom)
    = today when today is in the data year else Dec 1 of it; delivered_before = first month not
    yet delivered (today's month inside the data year, else Jan 1 of the following year)."""
    months = [_first_of_month(t["month_start"]) for t in trades]
    year = min(max(months).year, today.year)
    in_year = [m for m in months if m.year <= year]
    last = max(in_year) if in_year else min(months)
    if today.year == year:
        as_of, cutoff = today, date(today.year, today.month, 1)
    else:
        as_of = date(year, 12, 1)
        cutoff = date(year + 1, 1, 1) if today.year > year else date(year, 1, 1)
    return dict(year=year, last_month=last, as_of=as_of, delivered_before=cutoff)
