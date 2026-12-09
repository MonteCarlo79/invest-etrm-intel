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


# ── Task 2: writer ────────────────────────────────────────────────────────────

class _VW:
    def __init__(self):
        self.calls = []

    def _upload_item(self, area, filename, text, **kw):
        self.calls.append((area, filename))
        return {"path": f"{area}/{filename}", "etag": "e"}


@pytest.fixture
def vw(monkeypatch):
    fake = _VW()
    import services.knowledge_pool.vault_writer as real
    monkeypatch.setattr(real, "_upload_item", fake._upload_item)
    return fake


def test_write_uploads_dashboard_and_day(monkeypatch, vw):
    monkeypatch.setattr(mp, "load_frame", lambda pg, days=40: _frame())
    monkeypatch.setattr(mp, "load_names", lambda pg: NAMES)
    res = mp.write_mengxi_pnl_notes("pg", today=END + timedelta(days=2))
    assert res["ok"] is True and res["asof"] == END.isoformat()
    days = [(END - timedelta(days=i)).isoformat() for i in range(7)]
    assert vw.calls == [("trading/蒙西储能", "看板.md")] + [("trading/蒙西储能/日报", f"{d}.md") for d in days]


def test_write_db_failure_writes_nothing(monkeypatch, vw):
    def boom(pg, days=40):
        raise RuntimeError("db down")
    monkeypatch.setattr(mp, "load_frame", boom)
    res = mp.write_mengxi_pnl_notes("pg")
    assert res["ok"] is False and "db down" in res["error"] and vw.calls == []


def test_write_no_data(monkeypatch, vw):
    monkeypatch.setattr(mp, "load_frame", lambda pg, days=40: _frame().iloc[0:0])
    monkeypatch.setattr(mp, "load_names", lambda pg: NAMES)
    res = mp.write_mengxi_pnl_notes("pg")
    assert res == {"ok": False, "asof": None, "written": [], "error": "no cleared data"}
    assert vw.calls == []


def test_job_registered():
    import pathlib
    src = (pathlib.Path(__file__).resolve().parents[2] / "services/hermes/app.py").read_text()
    assert 'id="mengxi_pnl_notes"' in src and "hour=1, minute=0" in src


def test_writer_loads_enough_history(monkeypatch, vw):
    seen = {}
    def lf(pg, days=40):
        seen["days"] = days
        return _frame()
    monkeypatch.setattr(mp, "load_frame", lf)
    monkeypatch.setattr(mp, "load_names", lambda pg: NAMES)
    mp.write_mengxi_pnl_notes("pg", today=END)
    assert seen["days"] >= 70


def test_trend_partial_total_marked():
    txt = mp.render_dashboard(_frame(), NAMES, END, END)
    row = next(l for l in txt.splitlines() if l.startswith(f"| {END.isoformat()} |"))
    assert row.rstrip().endswith("(3/8) |")


def test_partial_upload_reported(monkeypatch):
    import services.knowledge_pool.vault_writer as real
    calls = []
    def up(area, filename, text, **kw):
        calls.append((area, filename, kw.get("conflict_behavior", "replace")))
        return None if len(calls) == 2 else {"path": "x"}
    monkeypatch.setattr(real, "_upload_item", up)
    monkeypatch.setattr(mp, "load_frame", lambda pg, days=70: _frame())
    monkeypatch.setattr(mp, "load_names", lambda pg: NAMES)
    res = mp.write_mengxi_pnl_notes("pg", today=END)
    assert res["ok"] is False and res["written"] == ["trading/蒙西储能/看板.md"]
    assert f"{END.isoformat()}.md" in res["error"]
    assert all(c[2] == "replace" for c in calls)


# ── 2026-12-08: exchange-cleared rung (ranking-report basis) + 实际执行 label ──

def test_exchange_daily_matches_ranking_basis():
    agg = pd.DataFrame([
        {"trade_date": END, "plant_name": "旭纯哈乐储能电站", "discharge_rev": 1_140_512.0,
         "charge_cost": 1_033_184.5, "discharge_mwh": 3_525.5},
        {"trade_date": END, "plant_name": "旭纯哈乐储能电站二", "discharge_rev": 1_140_512.0,
         "charge_cost": 1_033_184.5, "discharge_mwh": 3_525.5},
    ])
    rates = [("wuchuan", date(2026, 8, 1), 280.0)]
    out = mp.exchange_daily(agg, rates)
    row = out[(out.asset_code == "wuchuan") & (out.trade_date == END)].iloc[0]
    assert row["exchange_cleared_pnl"] == pytest.approx(2_281_024 - 2_066_369 + 7_051 * 280)


def test_comp_rate_latest_effective_default_350():
    rates = [("alashan", date(2026, 7, 1), 280.0)]
    assert mp.comp_rate(rates, "alashan", date(2026, 12, 4)) == 280.0
    assert mp.comp_rate(rates, "alashan", date(2026, 6, 30)) == 350.0
    assert mp.comp_rate(rates, "suyou", date(2026, 12, 4)) == 350.0


def test_dashboard_labels_actual_and_exchange_rung():
    df = _frame()
    df["exchange_cleared_pnl"] = 250_000.0
    txt = mp.render_dashboard(df, NAMES, END, END)
    assert "出清实收" not in txt
    assert "| 站 | 实际执行 |" in txt
    assert "| 申报 | 中标出清 | 实际执行 |" in txt
    assert "| 景蓝乌尔图 |" in txt and "25.0" in txt        # exchange rung shown in 万元
    assert "口径" in txt


def test_load_frame_queries_only_attribution_columns(monkeypatch):
    seen = {}
    class _C:
        def close(self): pass
    monkeypatch.setattr(mp, "_connect", lambda pg: _C())
    monkeypatch.setattr(mp.pd, "read_sql", lambda sql, conn, params=None: seen.setdefault("sql", sql) and pd.DataFrame())
    mp.load_frame("pg")
    assert "exchange_cleared_pnl" not in seen["sql"] and "cleared_actual_pnl" in seen["sql"]


# ── 2026-12-09: 场站日报 (station meter, station-reported revenue, faults, early estimate) ──

def _station(days, faults_on=None):
    rows = []
    for d in days:
        rows.append({"trade_date": d, "asset_code": "suyou", "meter_discharge_mwh": 650.0,
                     "station_revenue_yuan": 280_000.0, "estimate_pnl": 245_000.0,
                     "faults": ["3号PCS过流"] if d == faults_on else []})
    return pd.DataFrame(rows)


def test_columns_meter_and_station_revenue():
    txt = mp.render_dashboard(_frame(), NAMES, END, END, station=_station([END]))
    head = next(l for l in txt.splitlines() if l.startswith("| 站 | 实际执行 |"))
    assert "站端计量放电" in head and "场站自报价差（各站口径不一）" in head
    row = next(l for l in txt.splitlines() if l.startswith("| 景蓝乌尔图 | 20.0 |"))
    assert row.rstrip().endswith("| 650 | 28.0 |")


def test_estimate_rows_after_asof():
    d1, d2 = END + timedelta(days=1), END + timedelta(days=2)
    st = pd.concat([_station([END, d1, d2]),
                    pd.DataFrame([{"trade_date": d2, "asset_code": "wulate", "meter_discharge_mwh": 1.0,
                                   "station_revenue_yuan": 1.0, "estimate_pnl": 99_000.0, "faults": []}])])
    txt = mp.render_dashboard(_frame(), NAMES, END, d2 + timedelta(days=2), station=st)
    block = txt.split("## ⓪ 估算（场站日报，万元）")[1].split("## ")[0]
    assert f"| 站 | {d1.isoformat()} | {d2.isoformat()} |" in block
    assert "| 景蓝乌尔图 | 24.5 | 24.5 |" in block and "| 远景乌拉特 | — | 9.9 |" in block
    assert "⚠️" in txt                                  # staleness still measured on the attribution asof


def test_no_estimate_when_station_not_newer():
    txt = mp.render_dashboard(_frame(), NAMES, END, END, station=_station([END]))
    assert "## ⓪" not in txt


def test_fault_line():
    txt = mp.render_dashboard(_frame(), NAMES, END, END, station=_station([END], faults_on=END))
    assert "场站故障" in txt and f"景蓝乌尔图（{END.isoformat()}）：3号PCS过流" in txt


def test_station_load_failure_isolated(monkeypatch, vw):
    monkeypatch.setattr(mp, "load_frame", lambda pg, days=70: _frame())
    monkeypatch.setattr(mp, "load_names", lambda pg: NAMES)
    def boom(pg, days=70):
        raise RuntimeError("no table")
    monkeypatch.setattr(mp, "load_station", boom)
    assert mp.write_mengxi_pnl_notes("pg", today=END)["ok"] is True


def test_faults_use_each_stations_latest_report():
    later = END + timedelta(days=1)
    st = pd.concat([_station([END], faults_on=END),
                    pd.DataFrame([{"trade_date": later, "asset_code": "wulate", "meter_discharge_mwh": 1.0,
                                   "station_revenue_yuan": 1.0, "estimate_pnl": 1.0, "faults": []}])])
    txt = mp.render_dashboard(_frame(), NAMES, END, later, station=st)
    assert f"景蓝乌尔图（{END.isoformat()}）：3号PCS过流" in txt


def test_estimate_requires_fully_populated_curve(monkeypatch):
    sqls = []
    class _C:
        def close(self): pass
        def cursor(self):
            class Cur:
                def __enter__(s): return s
                def __exit__(s, *a): return False
                def execute(s, q): pass
                def fetchall(s): return []
            return Cur()
    monkeypatch.setattr(mp, "_connect", lambda pg: _C())
    monkeypatch.setattr(mp.pd, "read_sql", lambda sql, conn, params=None: sqls.append(sql) or pd.DataFrame())
    mp.load_station("pg")
    assert any("COUNT(actual_mw * node_price)" in q for q in sqls)


def test_station_render_error_isolated():
    bad = pd.DataFrame([{"trade_date": END + timedelta(days=1), "asset_code": "suyou"}])   # no faults/estimate cols
    txt = mp.render_dashboard(_frame(), NAMES, END, END, station=bad)
    assert "## ① 当日盈亏" in txt
