"""蒙西储能 daily P&L notes: renderers (Task 1) and writer (Task 2)."""
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from services.hermes import mengxi_pnl_notes as mp

RUNGS = ["pf_unrestricted_pnl", "pf_grid_feasible_pnl", "tt_forecast_optimal_pnl",
         "tt_strategy_pnl", "nominated_pnl", "cleared_actual_pnl"]
LOSSES = ["grid_restriction_loss", "forecast_error_loss", "strategy_error_loss",
          "nomination_loss", "execution_clearing_loss"]
NAMES = {"suyou": "景蓝乌尔图", "hangjinqi": "悦杭独贵", "wulate": "远景乌拉特"}
END = date(2026, 12, 5)


def _frame(end=END, days=8, last_suyou=200_000.0):
    rows = []
    for i in range(days):
        d = end - timedelta(days=days - 1 - i)
        for code in ("suyou", "hangjinqi", "wulate"):
            cleared = 100_000.0
            if code == "suyou" and d == end:
                cleared = last_suyou
            row = {"trade_date": d, "asset_code": code, **{c: 300_000.0 for c in RUNGS},
                   **{c: 10_000.0 for c in LOSSES}}
            row["cleared_actual_pnl"] = cleared
            if code == "suyou" and d == end:
                row["nomination_loss"] = 90_000.0      # the term that moved most
            rows.append(row)
    return pd.DataFrame(rows)


def test_data_date_latest_cleared():
    df = _frame()
    extra = pd.DataFrame([{"trade_date": END + timedelta(days=1), "asset_code": "suyou",
                           **{c: np.nan for c in RUNGS + LOSSES}}])
    assert mp.data_date(pd.concat([df, extra])) == END
    assert mp.data_date(df.iloc[0:0]) is None


def test_dashboard_sections_and_units():
    txt = mp.render_dashboard(_frame(), NAMES, END, END + timedelta(days=2))
    assert f"数据截至 {END.isoformat()}" in txt
    for h in ("① 当日盈亏", "② 价值阶梯", "③ 损失拆解", "④ 30日走势", "⑤ 异动"):
        assert h in txt
    assert "| 景蓝乌尔图 | 20.0 |" in txt          # 200,000 ¥ = 20.0 万元
    assert "2000" in txt                            # 200,000 / 100 MW = 2000 元/MW


def test_missing_station_dash():
    txt = mp.render_dashboard(_frame(), NAMES, END, END)
    line = next(l for l in txt.splitlines() if l.startswith("| bameng |"))
    assert "—" in line


def test_stale_warning():
    assert "⚠️" in mp.render_dashboard(_frame(), NAMES, END, END + timedelta(days=4))
    assert "⚠️" not in mp.render_dashboard(_frame(), NAMES, END, END + timedelta(days=3))


def test_movers_threshold_and_zero_mean():
    df = _frame()
    df.loc[(df.asset_code == "wulate") & (df.trade_date < END), "cleared_actual_pnl"] = 0.0
    df.loc[(df.asset_code == "wulate") & (df.trade_date == END), "cleared_actual_pnl"] = 50_000.0
    mv = mp.movers(df, END)
    codes = [m["asset_code"] for m in mv]
    assert codes == ["suyou"]
    assert mv[0]["pct"] == pytest.approx(100.0)
    assert mv[0]["term"] == "nomination_loss"


def test_mtd_month_boundary():
    first = date(2026, 12, 1)
    txt = mp.render_dashboard(_frame(end=first, last_suyou=150_000.0), NAMES, first, first)
    line = next(l for l in txt.splitlines() if l.startswith("| 景蓝乌尔图 |"))
    cells = [c.strip() for c in line.strip("|").split("|")]
    assert cells[1] == "15.0" and cells[4] == "15.0"   # 当日 and 本月累计 equal on the 1st


def test_day_note():
    txt = mp.render_day(_frame(), NAMES, END)
    assert txt.startswith("---\n")
    assert "note_type: trading_pnl" in txt and f"date: {END.isoformat()}" in txt
    assert "① 当日盈亏" in txt and "③ 损失拆解" in txt
    assert "④ 30日走势" not in txt and "⑤ 异动" not in txt
