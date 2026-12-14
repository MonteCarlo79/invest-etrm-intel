# -*- coding: utf-8 -*-
"""Daily contract position of 零碳46 from the exchange 日清算 (pure, no DB).

position % = 中长期合约电量 / 计量电量, judged against the 90–110 % band;
capture price = Σ(计量×RT) / Σ计量 against the simple RT average;
CfD value = Σ电能电费 − Σ(计量×RT) (the exchange's own identity).
"""
from __future__ import annotations

import pandas as pd

BAND_LOW, BAND_HIGH = 0.90, 1.10
_NEEDED = ["datetime", "metered_mwh", "contract_mwh", "rt_nodal_price", "energy_fee"]


def _classify(pos: float | None) -> str:
    if pos is None or pd.isna(pos):
        return "无计量"
    if pos > BAND_HIGH:
        return "超签"
    if pos < BAND_LOW:
        return "欠签"
    return "区间内"


def daily_position(clearing: pd.DataFrame) -> pd.DataFrame:
    """Per-day position, capture vs RT average, CfD value and band status."""
    if clearing.empty:
        return pd.DataFrame(columns=["date", "metered_mwh", "contract_mwh", "position_pct",
                                     "status", "capture_price", "rt_avg", "capture_vs_rt", "cfd_value_cny"])
    c = clearing[_NEEDED].copy()
    c["date"] = c["datetime"].dt.normalize()  # file runs 00:00 → 23:45, 96 intervals per calendar day
    c["spot"] = c["metered_mwh"] * c["rt_nodal_price"]
    g = c.groupby("date").agg(
        metered_mwh=("metered_mwh", "sum"), contract_mwh=("contract_mwh", "sum"),
        spot=("spot", "sum"), fee=("energy_fee", "sum"), rt_avg=("rt_nodal_price", "mean"),
    )
    g["position_pct"] = (g["contract_mwh"] / g["metered_mwh"]).where(g["metered_mwh"] > 0) * 100
    g["status"] = (g["position_pct"] / 100).map(_classify)
    g["capture_price"] = (g["spot"] / g["metered_mwh"]).where(g["metered_mwh"] > 0)
    g["capture_vs_rt"] = g["capture_price"] - g["rt_avg"]
    g["cfd_value_cny"] = g["fee"] - g["spot"]
    return g.drop(columns=["spot", "fee"]).reset_index()


def month_summary(daily: pd.DataFrame) -> dict:
    """Month roll-up from the daily frame (position is volume-weighted, not a mean of %)."""
    met, con = float(daily["metered_mwh"].sum()), float(daily["contract_mwh"].sum())
    return {
        "metered_mwh": met, "contract_mwh": con,
        "position_pct": con / met * 100 if met else None,
        "cfd_value_cny": float(daily["cfd_value_cny"].sum()),
        "over_days": int((daily["status"] == "超签").sum()),
        "under_days": int((daily["status"] == "欠签").sum()),
        "days": int(len(daily)),
    }
