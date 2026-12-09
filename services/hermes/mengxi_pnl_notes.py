"""蒙西储能 daily P&L notes for the Obsidian vault (trading/蒙西储能/).

Reads the trading book's attribution ladder (reports.bess_asset_daily_attribution, ¥ incl.
compensation) and renders plain markdown: a daily-rewritten 看板 and one note per data date.
Spec: docs/superpowers/specs/2026-12-08-mengxi-pnl-obsidian-design.md
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

import pandas as pd

logger = logging.getLogger(__name__)

AREA = "trading/蒙西储能"
DAY_AREA = "trading/蒙西储能/日报"
STALE_DAYS = 3
MOVER_PCT = 30.0
LOAD_DAYS = 70       # covers MTD + 30-day trend + 7-day means even when data runs ~9 days late
REFRESH_DAYS = 7    # day notes re-rendered each run (late stations, catch-up recomputes)

# Owner ratings 2026-11-23 (MW).
STATIONS: dict[str, int] = {"suyou": 100, "hangjinqi": 100, "siziwangqi": 100, "wulate": 100,
                            "gushanliang": 500, "bameng": 1000, "wuchuan": 1000, "alashan": 1000}
RUNGS = [("pf_unrestricted_pnl", "PF"), ("pf_grid_feasible_pnl", "电网可行PF"),
         ("tt_forecast_optimal_pnl", "预测最优"), ("tt_strategy_pnl", "策略"),
         ("nominated_pnl", "申报"), ("exchange_cleared_pnl", "中标出清"),
         ("cleared_actual_pnl", "实际执行")]
LOSSES = [("grid_restriction_loss", "电网限制"), ("forecast_error_loss", "预测误差"),
          ("strategy_error_loss", "策略"), ("nomination_loss", "申报"),
          ("execution_clearing_loss", "出清执行")]
CLEARED = "cleared_actual_pnl"
EXCHANGE = "exchange_cleared_pnl"
DEFAULT_COMP = 350.0
# Exchange plant names per station (libs/trading_book/registry cleared_names, 2026-12-08).
PLANTS: dict[str, tuple[str, ...]] = {
    "suyou": ("景蓝乌尔图储能电站",), "hangjinqi": ("悦杭独贵储能电站",),
    "siziwangqi": ("景通四益堂储能电站",), "wulate": ("远景乌拉特储能电站",),
    "gushanliang": ("裕昭沙子坝储能电站",), "bameng": ("景怡查干哈达储能电站",),
    "wuchuan": ("旭纯哈乐储能电站", "旭纯哈乐储能电站二"), "alashan": ("景敖乌珠日储能电站",),
}
BASIS_NOTE = ("口径：实际执行 = 场站实际执行电量（调度计划表）× 价格 + 放电补偿，最接近结算；"
              "中标出清 = 交易所中标电量 × 本站出清价 + 放电补偿，与《蒙西BESS排名日报》同口径"
              "（交易所日界与运营表错开一个 15 分钟时段；③ 损失按申报→实际执行拆解，不经中标出清）。")
DASH = "—"


def _num(v) -> float | None:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else f


def _wan(v) -> str:
    f = _num(v)
    return DASH if f is None else f"{f / 1e4:.1f}"


def _signed_wan(v) -> str:
    f = _num(v)
    return DASH if f is None else f"{f / 1e4:+.1f}"


def _pct(v) -> str:
    f = _num(v)
    return DASH if f is None else f"{f:+.0f}%"


def _name(names: dict, code: str) -> str:
    return names.get(code) or code


def _table(header: list[str], rows: list[list[str]]) -> list[str]:
    return (["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
            + ["| " + " | ".join(r) + " |" for r in rows])


def _value(df: pd.DataFrame, code: str, day: date, col: str) -> float | None:
    if col not in df.columns:
        return None
    hit = df[(df["asset_code"] == code) & (df["trade_date"] == day)]
    return None if hit.empty else _num(hit[col].iloc[0])


def _mean7(df: pd.DataFrame, code: str, day: date, col: str) -> float | None:
    win = df[(df["asset_code"] == code) & (df["trade_date"] < day)
             & (df["trade_date"] >= day - timedelta(days=7))][col].dropna()
    return None if win.empty else float(win.mean())


def data_date(df: pd.DataFrame) -> date | None:
    """Latest trade_date with a cleared value for at least one station."""
    if df is None or df.empty:
        return None
    hit = df.loc[df[CLEARED].notna(), "trade_date"]
    return None if hit.empty else max(hit)


def movers(df: pd.DataFrame, asof: date) -> list[dict]:
    """Stations whose cleared P&L on *asof* is ≥ ±30 % from their prior-7-day mean."""
    out = []
    for code in STATIONS:
        cleared, mean7 = _value(df, code, asof, CLEARED), _mean7(df, code, asof, CLEARED)
        if cleared is None or not mean7:
            continue
        pct = (cleared - mean7) / abs(mean7) * 100.0
        if abs(pct) < MOVER_PCT:
            continue
        deltas = {}
        for col, _ in LOSSES:
            v, m = _value(df, code, asof, col), _mean7(df, code, asof, col)
            if v is not None and m is not None:
                deltas[col] = v - m
        term = max(deltas, key=lambda c: abs(deltas[c])) if deltas else None
        out.append({"asset_code": code, "cleared": cleared, "mean7": mean7, "pct": pct, "term": term})
    return sorted(out, key=lambda m: -abs(m["pct"]))


def _svalue(station, code: str, day: date, col: str):
    if station is None or station.empty or col not in station.columns:
        return None
    hit = station[(station["asset_code"] == code) & (station["trade_date"] == day)]
    return None if hit.empty else hit[col].iloc[0]


def _mwh(v) -> str:
    f = _num(v)
    return DASH if f is None else f"{f:.0f}"


def _section_pnl(df: pd.DataFrame, names: dict, day: date, station=None) -> list[str]:
    rows = []
    month = df[(df["trade_date"] >= day.replace(day=1)) & (df["trade_date"] <= day)]
    for code, mw in STATIONS.items():
        v = _value(df, code, day, CLEARED)
        prev = _value(df, code, day - timedelta(days=1), CLEARED)
        mean7 = _mean7(df, code, day, CLEARED)
        mtd = month[month["asset_code"] == code][CLEARED].dropna()
        rows.append([
            _name(names, code), _wan(v),
            _signed_wan(v - prev) if v is not None and prev is not None else DASH,
            _pct((v - mean7) / abs(mean7) * 100.0) if v is not None and mean7 else DASH,
            _wan(mtd.sum()) if not mtd.empty else DASH,
            f"{v / mw:.0f}" if v is not None else DASH,
            _wan(_value(df, code, day, EXCHANGE)),
            _mwh(_svalue(station, code, day, "meter_discharge_mwh")),
            _wan(_svalue(station, code, day, "station_revenue_yuan")),
        ])
    return ["## ① 当日盈亏（万元）", ""] + _table(
        ["站", "实际执行", "vs前日", "vs7日均", "本月累计", "元/MW·日", "中标出清",
         "站端计量放电(MWh)", "场站自报价差（各站口径不一）"], rows)


def _section_estimate(station, names: dict, days: list) -> list[str]:
    rows = [[_name(names, code)] + [_wan(_svalue(station, code, d, "estimate_pnl")) for d in days]
            for code in STATIONS]
    return (["## ⓪ 估算（场站日报，万元）", "",
             "> 归因数据尚未覆盖这些日期：按场站日报的实际充放曲线 × 本站节点电价 + 放电补偿估算，价格完整后以①为准。", ""]
            + _table(["站"] + [d.isoformat() for d in days], rows))


def _section_faults(station, names: dict, day: date | None = None) -> list[str]:
    """Faults from each station's own latest report (or from *day* only, for a day note)."""
    lines = []
    for code in STATIONS:
        rows = station[station["asset_code"] == code]
        rows = rows[rows["trade_date"] == day] if day is not None else rows
        if rows.empty:
            continue
        last = rows.loc[rows["trade_date"].idxmax()]
        faults = last["faults"]
        if isinstance(faults, (list, tuple)) and faults:
            lines.append(f"- {_name(names, code)}（{last['trade_date'].isoformat()}）："
                         + "；".join(str(f) for f in faults[:5])
                         + (f"（另 {len(faults) - 5} 条）" if len(faults) > 5 else ""))
    title = "## ⑥ 场站故障（场站日报" + (f"，{day.isoformat()}）" if day is not None else "，各站最新一期）")
    return [title, ""] + (lines or ["无"])


def _section_cols(df: pd.DataFrame, names: dict, day: date, title: str, cols) -> list[str]:
    rows = [[_name(names, code)] + [_wan(_value(df, code, day, c)) for c, _ in cols]
            for code in STATIONS]
    return [title, ""] + _table(["站"] + [h for _, h in cols], rows)


def _section_trend(df: pd.DataFrame, names: dict, day: date) -> list[str]:
    win = df[(df["trade_date"] <= day) & (df["trade_date"] > day - timedelta(days=30))]
    rows = []
    for d in sorted(win["trade_date"].unique(), reverse=True):
        vals = [_value(win, code, d, CLEARED) for code in STATIONS]
        present = [v for v in vals if v is not None]
        total = _wan(sum(present)) if present else DASH
        if present and len(present) < len(STATIONS):
            total += f" ({len(present)}/{len(STATIONS)})"
        rows.append([str(d)] + [_wan(v) for v in vals] + [total])
    return ["## ④ 30日走势（实际执行，万元）", ""] + _table(
        ["日期"] + [_name(names, c) for c in STATIONS] + ["合计"], rows)


def _section_movers(df: pd.DataFrame, names: dict, day: date) -> list[str]:
    labels = dict(LOSSES)
    mv = movers(df, day)
    lines = ["## ⑤ 异动（实际执行偏离7日均 ≥30%）", ""]
    if not mv:
        return lines + ["无"]
    return lines + [f"- {_name(names, m['asset_code'])}：{_wan(m['cleared'])} 万元，"
                    f"7日均 {_wan(m['mean7'])}（{_pct(m['pct'])}），变化最大的环节：{labels.get(m['term'], DASH)}"
                    for m in mv]


def render_dashboard(df: pd.DataFrame, names: dict, asof: date, today: date, station=None) -> str:
    lines = ["---", "note_type: trading_dashboard", "market: 蒙西", f"asof: {asof.isoformat()}",
             "source: reports.bess_asset_daily_attribution", "---", "",
             "# 蒙西储能交易看板", "",
             f"数据截至 {asof.isoformat()}（价格完整日；每日 09:00 自动更新，金额含放电补偿）", "",
             BASIS_NOTE, ""]
    if (today - asof).days > STALE_DAYS:
        lines += [f"> ⚠️ 数据已滞后 {(today - asof).days} 天，请检查结算/价格管道。", ""]
    latest = None
    try:
        latest = max(station["trade_date"]) if station is not None and not station.empty else None
        if latest is not None and latest > asof:
            days = sorted(d for d in station["trade_date"].unique() if d > asof)[-5:]
            lines += _section_estimate(station, names, days) + [""]
    except Exception as exc:   # station sections are optional; the attribution notes still go out
        logger.warning("[mengxi_pnl_notes] station estimate section failed: %s", exc)
        latest, station = None, None
    for sec in (_section_pnl(df, names, asof, station),
                _section_cols(df, names, asof, "## ② 价值阶梯（万元）", RUNGS),
                _section_cols(df, names, asof, "## ③ 损失拆解（万元）", LOSSES),
                _section_trend(df, names, asof), _section_movers(df, names, asof)):
        lines += sec + [""]
    if latest is not None:
        try:
            lines += _section_faults(station, names) + [""]
        except Exception as exc:
            logger.warning("[mengxi_pnl_notes] station fault section failed: %s", exc)
    lines.append(f"日报：[[{DAY_AREA}/{asof.isoformat()}]]")
    return "\n".join(lines) + "\n"


def render_day(df: pd.DataFrame, names: dict, day: date, station=None) -> str:
    lines = ["---", "note_type: trading_pnl", "market: 蒙西", f"date: {day.isoformat()}",
             "source: reports.bess_asset_daily_attribution", "---", "",
             f"# 蒙西储能 {day.isoformat()} 盈亏", "", BASIS_NOTE, ""]
    secs = [_section_pnl(df, names, day, station),
            _section_cols(df, names, day, "## ② 价值阶梯（万元）", RUNGS),
            _section_cols(df, names, day, "## ③ 损失拆解（万元）", LOSSES)]
    if station is not None and not station.empty:
        try:
            secs.append(_section_faults(station, names, day))
        except Exception as exc:
            logger.warning("[mengxi_pnl_notes] station fault section failed: %s", exc)
    for sec in secs:
        lines += sec + [""]
    lines.append(f"看板：[[{AREA}/看板]]")
    return "\n".join(lines) + "\n"


# ── Exchange-cleared rung (same basis as the ranking report) ────────────────────

def comp_rate(rates, code: str, day: date) -> float:
    """Latest rate effective on or before *day*'s month; 350 when none."""
    month = day.replace(day=1)
    hits = [(m, r) for c, m, r in rates if c == code and m <= month]
    return float(max(hits)[1]) if hits else DEFAULT_COMP


def exchange_daily(agg: pd.DataFrame, rates) -> pd.DataFrame:
    """Per-plant daily aggregates → per-station ¥: discharge revenue − charge cost +
    discharge MWh × compensation rate."""
    to_code = {p: c for c, ps in PLANTS.items() for p in ps}
    if agg is None or agg.empty:
        return pd.DataFrame(columns=["trade_date", "asset_code", EXCHANGE])
    a = agg.assign(asset_code=agg["plant_name"].map(to_code)).dropna(subset=["asset_code"])
    g = a.groupby(["trade_date", "asset_code"], as_index=False)[
        ["discharge_rev", "charge_cost", "discharge_mwh"]].sum()
    g[EXCHANGE] = [r.discharge_rev - r.charge_cost + r.discharge_mwh * comp_rate(rates, r.asset_code, r.trade_date)
                   for r in g.itertuples()]
    return g[["trade_date", "asset_code", EXCHANGE]]


# ── I/O ───────────────────────────────────────────────────────────────────────

def _connect(pg_url: str):
    import psycopg2
    return psycopg2.connect(pg_url.replace("postgresql+psycopg2://", "postgresql://", 1),
                            connect_timeout=10)


def load_frame(pg_url: str, days: int = LOAD_DAYS) -> pd.DataFrame:
    """Attribution ladder for the 8 stations over the last *days* days."""
    cols = ", ".join([c for c, _ in RUNGS if c != EXCHANGE] + [c for c, _ in LOSSES])
    conn = _connect(pg_url)
    try:
        df = pd.read_sql(
            f"SELECT trade_date, asset_code, {cols} FROM reports.bess_asset_daily_attribution "
            "WHERE asset_code = ANY(%(codes)s) AND trade_date >= current_date - %(days)s",
            conn, params={"codes": list(STATIONS), "days": int(days)})
    finally:
        conn.close()
    if not df.empty:
        df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date
    return df


def load_exchange(pg_url: str, days: int = LOAD_DAYS) -> pd.DataFrame:
    """Exchange cleared energy (stored as interval-average MW → ÷4 for MWh) × the plant's
    cleared price, per plant and data_date — the ranking report's SQL basis."""
    conn = _connect(pg_url)
    try:
        agg = pd.read_sql(
            "SELECT data_date AS trade_date, plant_name, "
            "SUM(CASE WHEN cleared_energy_mwh > 0 THEN cleared_energy_mwh * cleared_price ELSE 0 END) / 4 AS discharge_rev, "
            "SUM(CASE WHEN cleared_energy_mwh < 0 THEN -cleared_energy_mwh * cleared_price ELSE 0 END) / 4 AS charge_cost, "
            "SUM(CASE WHEN cleared_energy_mwh > 0 THEN cleared_energy_mwh ELSE 0 END) / 4 AS discharge_mwh "
            "FROM marketdata.md_id_cleared_energy "
            "WHERE data_date >= current_date - %(days)s AND plant_name = ANY(%(plants)s) "
            "GROUP BY 1, 2",
            conn, params={"days": int(days), "plants": [p for ps in PLANTS.values() for p in ps]})
        with conn.cursor() as cur:
            cur.execute("SELECT asset_code, effective_month, compensation_yuan_per_mwh "
                        "FROM core.asset_monthly_compensation WHERE active_flag = TRUE")
            rates = [(c, m, float(r)) for c, m, r in cur.fetchall()]
    finally:
        conn.close()
    if not agg.empty:
        agg["trade_date"] = pd.to_datetime(agg["trade_date"]).dt.date
    return exchange_daily(agg, rates)


def load_station(pg_url: str, days: int = LOAD_DAYS) -> pd.DataFrame:
    """场站日报: meter discharge, station-reported revenue, faults, and an estimate from the station's own
    actual curve × node price + discharge × compensation rate."""
    conn = _connect(pg_url)
    try:
        daily = pd.read_sql(
            "SELECT report_date AS trade_date, asset_code, discharge_mwh AS meter_discharge_mwh, "
            "spread_revenue_yuan AS station_revenue_yuan, faults "
            "FROM marketdata.bess_station_daily_report WHERE report_date >= current_date - %(days)s",
            conn, params={"days": int(days)})
        curve = pd.read_sql(
            "SELECT report_date AS trade_date, asset_code, "
            "SUM(actual_mw * node_price) * 0.25 AS market_yuan, "
            "SUM(GREATEST(actual_mw, 0)) * 0.25 AS discharge_mwh, COUNT(actual_mw * node_price) AS n "
            "FROM marketdata.bess_station_96 WHERE report_date >= current_date - %(days)s GROUP BY 1, 2",
            conn, params={"days": int(days)})
        with conn.cursor() as cur:
            cur.execute("SELECT asset_code, effective_month, compensation_yuan_per_mwh "
                        "FROM core.asset_monthly_compensation WHERE active_flag = TRUE")
            rates = [(c, m, float(r)) for c, m, r in cur.fetchall()]
    finally:
        conn.close()
    for f in (daily, curve):
        if not f.empty:
            f["trade_date"] = pd.to_datetime(f["trade_date"]).dt.date
    if not curve.empty:
        curve = curve[curve["n"] == 96].copy()      # only fully populated curves give an estimate
        curve["estimate_pnl"] = [r.market_yuan + r.discharge_mwh * comp_rate(rates, r.asset_code, r.trade_date)
                                 for r in curve.itertuples()]
        daily = daily.merge(curve[["trade_date", "asset_code", "estimate_pnl"]],
                            on=["trade_date", "asset_code"], how="left")
    if daily.empty or "asset_code" not in daily.columns:
        return pd.DataFrame(columns=["trade_date", "asset_code", "meter_discharge_mwh",
                                     "station_revenue_yuan", "faults", "estimate_pnl"])
    return daily[daily["asset_code"].isin(list(STATIONS))]


def load_names(pg_url: str) -> dict:
    conn = _connect(pg_url)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT asset_code, name FROM marketdata.rm_assets WHERE asset_code = ANY(%s)",
                        (list(STATIONS),))
            return {code: name for code, name in cur.fetchall() if code and name}
    finally:
        conn.close()


def write_mengxi_pnl_notes(pg_url: str, today: date | None = None) -> dict:
    """Rewrite 看板.md and the day notes of the last 7 data dates (late stations and
    catch-up recomputes land in them). Never raises."""
    from zoneinfo import ZoneInfo
    from datetime import datetime
    from services.knowledge_pool import vault_writer as vw
    res = {"ok": False, "asof": None, "written": [], "error": None}
    try:
        today = today or datetime.now(ZoneInfo("Asia/Shanghai")).date()
        df = load_frame(pg_url, days=LOAD_DAYS)
        if not df.empty:
            try:
                df = df.merge(load_exchange(pg_url), on=["trade_date", "asset_code"], how="left")
            except Exception as exc:   # the rung shows "—"; the notes still go out
                logger.warning("[mengxi_pnl_notes] exchange rung failed: %s", exc)
        asof = data_date(df)
        if asof is None:
            res["error"] = "no cleared data"
            return res
        names = load_names(pg_url)
        try:
            station = load_station(pg_url)
        except Exception as exc:   # notes still render, with "—"
            logger.warning("[mengxi_pnl_notes] station reports failed: %s", exc)
            station = None
        res["asof"] = asof.isoformat()
        days = sorted((d for d in df.loc[df[CLEARED].notna(), "trade_date"].unique() if d <= asof),
                      reverse=True)[:REFRESH_DAYS]
        uploads = [(AREA, "看板.md", render_dashboard(df, names, asof, today, station))]
        uploads += [(DAY_AREA, f"{d.isoformat()}.md", render_day(df, names, d, station)) for d in days]
        for area, fname, text in uploads:
            item = vw._upload_item(area, fname, text)
            if item is None:
                raise RuntimeError(f"upload {area}/{fname} failed: {getattr(vw, 'last_error', None)}")
            res["written"].append(f"{area}/{fname}")
        res["ok"] = True
    except Exception as exc:
        logger.warning("[mengxi_pnl_notes] failed: %s", exc)
        res["error"] = str(exc)[:300]
    logger.info("[mengxi_pnl_notes] %s", res)
    return res
