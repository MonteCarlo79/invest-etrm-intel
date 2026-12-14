# -*- coding: utf-8 -*-
"""零碳46 raw per-session 成交单 parser (省内, from August 2026).

From August the exchange no longer ships a monthly 总表 for 省内 — only one
workbook per trading session (``<品种>(<开始>-<结束>).xlsx``) with 15-min rows
``日期 / 时间 / 电力(MW) / 电价``. The session name and delivery window live in
the filename; MWh = MW × 0.25 h. 置换 / 月内融合 sessions can carry negative MW.

Annual / multi-month products are repeated in every month folder, so volumes
are sliced by delivery month and each month is read from its own folder only.
"""
from __future__ import annotations

import re
import warnings
from pathlib import Path

import pandas as pd

INTERVAL_H = 0.25
_NAME_RE = re.compile(r"^(?P<product>.+?)\((?P<start>\d{8})-(?P<end>\d{8})\)$")
_FOLDER_RE = re.compile(r"(\d{1,2})月")
SESSION_COLUMNS = ["product", "window_start", "window_end", "delivery_month",
                   "volume_mwh", "energy_price", "source_file"]


def _f(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_session_file(path: str | Path) -> pd.DataFrame:
    """One session workbook -> 15-min rows: product, window, date, time, mw, price, mwh, delivery_month."""
    import openpyxl

    path = Path(path)
    m = _NAME_RE.match(path.stem)
    if not m:
        raise ValueError(f"cannot read product/window from filename: {path.name}")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        wb = openpyxl.load_workbook(path)  # read_only mode misreports dimensions
    ws = wb[wb.sheetnames[0]]
    rows = []
    for i, r in enumerate(ws.iter_rows(values_only=True)):
        if i == 0 or r[0] is None:
            continue
        rows.append((str(r[0])[:10], str(r[1]), _f(r[2]), _f(r[3])))
    df = pd.DataFrame(rows, columns=["date", "time", "mw", "price"])
    df["mwh"] = df["mw"] * INTERVAL_H
    df["product"] = m["product"]
    df["window_start"] = m["start"]
    df["window_end"] = m["end"]
    # interval-end stamps: 00:15 ... 24:00 all belong to the printed date
    df["delivery_month"] = df["date"].str[:7]
    df["source_file"] = path.name
    return df


def summarise_session(rows: pd.DataFrame) -> pd.DataFrame:
    """Per (product, window, delivery_month): net MWh and MWh-weighted price."""
    out = []
    keys = ["product", "window_start", "window_end", "delivery_month", "source_file"]
    for k, g in rows.groupby(keys, sort=True):
        vol = float(g["mwh"].sum())
        ok = g.dropna(subset=["mwh", "price"])
        price = float((ok["mwh"] * ok["price"]).sum() / vol) if vol else None
        out.append(dict(zip(keys, k), volume_mwh=vol, energy_price=price))
    return pd.DataFrame(out, columns=SESSION_COLUMNS)


def folder_month(folder: Path, year: int = 2026) -> str | None:
    m = _FOLDER_RE.search(folder.name)
    return f"{year}-{int(m.group(1)):02d}" if m else None


def load_sessions(root: str | Path, channel: str = "省内成交") -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read every ``<root>/*<N>月*/<channel>/*.xlsx``.

    Returns (summary, intervals). For each month folder only rows whose
    delivery month equals the folder month are kept (the same annual product
    reappears in every folder).
    """
    summ, ivs = [], []
    for folder in sorted(Path(root).iterdir()):
        month = folder_month(folder)
        sub = folder / channel
        if month is None or not sub.is_dir():
            continue
        for f in sorted(sub.glob("*.xlsx")):
            rows = parse_session_file(f)
            rows = rows[rows["delivery_month"] == month]
            if rows.empty:
                continue
            ivs.append(rows)
            summ.append(summarise_session(rows))
    summary = pd.concat(summ, ignore_index=True) if summ else pd.DataFrame(columns=SESSION_COLUMNS)
    intervals = pd.concat(ivs, ignore_index=True) if ivs else pd.DataFrame()
    return summary, intervals


def monthly_totals(summary: pd.DataFrame) -> pd.DataFrame:
    """Net volume and weighted price per delivery month across all sessions."""
    out = []
    for month, g in summary.groupby("delivery_month"):
        vol = float(g["volume_mwh"].sum())
        px = float((g["volume_mwh"] * g["energy_price"].fillna(0)).sum() / vol) if vol else None
        out.append({"delivery_month": month, "volume_mwh": vol, "energy_price": px})
    return pd.DataFrame(out)
