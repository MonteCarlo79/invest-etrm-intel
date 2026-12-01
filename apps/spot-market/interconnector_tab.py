# apps/spot-market/interconnector_tab.py
"""Interconnector tab. Rendered from app.py.

Two sub-tabs: 总览 (national matrix → province cockpit → detail expanders holding the
former S1–S5 sections) and 数据与假设 (uploads, editors, grid/capacity reference snapshot).
"""
from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from streamlit_echarts import Map, st_echarts

from services.interconnector import connectivity as ic_conn
from services.interconnector import data as ic_data
from services.interconnector import forecast as ic_fc
from services.interconnector import grid_snapshot as ic_grid
from services.interconnector import headroom as ic_head
from services.interconnector import ingest as ic_ingest
from services.interconnector import model as ic_model
from services.interconnector import monthly as ic_monthly
from services.interconnector import prices as ic_prices
from services.interconnector import topology as ic_topo
from services.interconnector import views as ic_views
from services.interconnector.registry import get_channels

_REPO = Path(__file__).resolve().parents[2]
_GEO_PATH = _REPO / "assets" / "geo" / "china_provinces.json"
_GRID_JSON = _REPO / "data" / "nodal" / "网架图" / "中国网架装机离线页面_可分享" / "grid_data.json"
_NO_TRADES = "尚未导入华东跨省数据汇总 — 请在「数据与假设」导入。"

# Click handler (Task 1 spike §5): _ts nonce is MANDATORY — chart_event is
# persistent component state, so without a per-event timestamp every unrelated
# rerun would re-process the last click. meta carries the full channel/flow
# dict for series (line) clicks — rendered as a detail card in the side panel;
# geo clicks drive the province panel below.
_CLICK_JS = ("function(params) { return {name: params.name || null, "
             "componentType: params.componentType, seriesType: params.seriesType || null, "
             "meta: (params.data && params.data.meta) ? params.data.meta : null, "
             "_ts: Date.now()}; }")

_SUFFIXES = ("壮族自治区", "回族自治区", "维吾尔自治区", "特别行政区", "自治区", "省", "市")


def _short(name: str) -> str:
    """'山东省' → '山东', '内蒙古自治区' → '内蒙古' (registry send_prov/recv_prov form)."""
    for s in _SUFFIXES:
        name = name.replace(s, "")
    return name


@st.cache_data(ttl=3600)
def _geo() -> dict:
    return json.loads(_GEO_PATH.read_text())


# province centroids for flows view — loaded from GeoJSON + sub-province anchors
@st.cache_data(ttl=3600)
def _flow_coords() -> dict:
    coords = {}
    for f in _geo()["features"]:
        p = f["properties"]
        c = p.get("centroid") or p.get("center")
        if c:
            coords[_short(p["name"])] = c
    coords.update(ic_topo.FLOW_COORDS)
    return coords


_NUM_TRADE_COLS = ("vol_pre_mwh", "vol_post_mwh", "send_price", "land_price",
                   "jingrong_vol_mwh", "jingrong_price", "channel_fee")


def _f(v):
    """NUMERIC comes back from psycopg2 as Decimal — coerce to float/None so
    aggregations and echarts JSON serialization see plain floats."""
    return None if v is None or pd.isna(v) else float(v)


@st.cache_data(ttl=300)
def _trades(_conn) -> list[dict]:
    df = pd.read_sql("SELECT * FROM staging.interconnector_trades", _conn)
    for c in _NUM_TRADE_COLS:
        if c in df.columns:
            df[c] = df[c].map(_f)
    # Series.map re-coerces None back to NaN (float64 inference), and on pandas 3.x
    # df.where(pd.notna(df), None) no longer converts NaN→None — astype(object) first
    # is the only form that preserves None through to_dict.
    return df.astype(object).where(pd.notna(df), None).to_dict("records")


@st.cache_data(ttl=300)
def _channels(_conn) -> list[dict]:
    """DB rows → registry-shaped dicts (send/recv/formal renamed, sc/rc rebuilt
    from lon/lat, numerics coerced to float)."""
    df = pd.read_sql("SELECT * FROM staging.interconnector_channels", _conn)
    if df.empty:
        return []
    return [dict(name=r["name"], formal=r["formal_name"],
                 send=r["send_station"], send_prov=r["send_prov"],
                 sc=[float(r["send_lon"]), float(r["send_lat"])],
                 recv=r["recv_station"], recv_prov=r["recv_prov"],
                 rc=[float(r["recv_lon"]), float(r["recv_lat"])],
                 kv=r["kv"], gw=float(r["gw"]), commissioned=r["commissioned"],
                 km=_f(r["km"]), category=r["category"], note=r["note"])
            for r in df.to_dict("records")]


@st.cache_data(ttl=300)
def _interprov_flow(_conn, start, end) -> list[dict]:
    # province_cn/province_share feed the A5 share table; price_chg_pct the
    # 环比 distribution — all parsed per-row by interprov_parser.
    return pd.read_sql(
        "SELECT report_date, direction, metric_type, price_yuan_kwh, total_vol_100gwh,"
        " province_cn, province_share, price_chg_pct"
        " FROM staging.spot_interprov_flow WHERE report_date BETWEEN %s AND %s",
        _conn, params=(start, end)).to_dict("records")


@st.cache_data(ttl=300)
def _exchange_monthly(_conn) -> pd.DataFrame:
    """S3 A2 inputs — numerics coerced here (NUMERIC→Decimal breaks .mean())."""
    df = pd.read_sql(
        "SELECT province, report_month, medium_longterm_volume_gwh, contract_avg_price_yuan_mwh,"
        " spot_avg_price_yuan_mwh, wind_volume_gwh, solar_volume_gwh"
        " FROM staging.exchange_monthly_metrics", _conn)
    df["report_month"] = pd.to_datetime(df["report_month"]).dt.date
    for c in ("medium_longterm_volume_gwh", "contract_avg_price_yuan_mwh",
              "spot_avg_price_yuan_mwh", "wind_volume_gwh", "solar_volume_gwh"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


@st.cache_data(ttl=300)
def _contract_prices(_conn) -> pd.DataFrame:
    df = pd.read_sql(
        "SELECT province, report_month, contract_avg_price_yuan_mwh"
        " FROM staging.exchange_monthly_metrics", _conn)
    df["report_month"] = pd.to_datetime(df["report_month"])
    return df


@st.cache_data(ttl=300)
def _spot_monthly_avg(_conn) -> pd.DataFrame:
    # Unbounded GROUP BY over marketdata.spot_prices_hourly (the platform's
    # largest table) — must not run on every rerun; the 5-min cache bounds it.
    return pd.read_sql(
        "SELECT province, date_trunc('month', datetime)::date AS m,"
        " AVG(da_price) AS p FROM marketdata.spot_prices_hourly"
        " GROUP BY 1, 2", _conn)


@st.cache_data(ttl=300)
def _agreements(_conn) -> list[dict]:
    rows = ic_ingest.get_agreements(_conn)
    for r in rows:  # NUMERIC → Decimal breaks st.data_editor numeric editing
        r["annual_gwh"] = float(r["annual_gwh"]) if r["annual_gwh"] is not None else None
    return rows


@st.cache_data(ttl=300)
def _maintenance(_conn) -> list[dict]:
    return ic_ingest.get_maintenance(_conn)


@st.cache_resource
def _engine():
    """SQLAlchemy engine for the text()-based loaders — render() gets a raw psycopg2
    conn, which pd.read_sql(text(...)) cannot use. Same URL chain as app.py."""
    url = (os.environ.get("PGURL") or os.environ.get("DATABASE_URL")
           or os.environ.get("DB_URL") or "postgresql://postgres:root@127.0.0.1:5433/marketdata")
    return create_engine(ic_prices.psycopg2_url(url), pool_pre_ping=True)


@st.cache_data(ttl=3600)
def _price_history(_engine) -> pd.DataFrame:
    """Province monthly RT (元/MWh): spot_daily, or LingFeng hourly where fuller."""
    return ic_prices.choose_history(
        ic_prices.monthly_rt_from_daily(ic_prices.load_spot_daily(_engine)),
        ic_prices.monthly_rt_from_hourly(ic_prices.load_hourly_rt_monthly(_engine)))


@st.cache_data(ttl=3600)
def _mtm(_engine) -> pd.DataFrame:
    return ic_prices.mtm_monthly(ic_prices.load_mtm(_engine))


@st.cache_data(ttl=3600)
def _contract(_engine) -> pd.DataFrame:
    return ic_prices.contract_monthly(ic_prices.load_contract(_engine))


def _latest_grid(engine, table: str, cols: str) -> pd.DataFrame:
    try:
        return pd.read_sql(text(
            f"SELECT {cols} FROM staging.{table} WHERE snapshot_label = "
            f"(SELECT snapshot_label FROM staging.{table} ORDER BY loaded_at DESC LIMIT 1)"), engine)
    except Exception:  # tables not created until the first snapshot load
        return pd.DataFrame(columns=[c.strip() for c in cols.split(",")])


@st.cache_data(ttl=3600)
def _grid_capacity(_engine) -> tuple[list[dict], dict]:
    """(rows province/gen_type/capacity_mw/project_count, {gen_type: vintage}) of the latest snapshot."""
    df = _latest_grid(_engine, "grid_province_capacity",
                      "province, gen_type, capacity_mw, project_count, vintage, source, snapshot_label")
    rows = [dict(r, capacity_mw=_f(r["capacity_mw"]))
            for r in df.astype(object).where(pd.notna(df), None).to_dict("records")]
    vint = {r["gen_type"]: r["vintage"] for r in rows if r.get("vintage")}
    return rows, vint


@st.cache_data(ttl=3600)
def _grid_projects(_engine) -> list[dict]:
    df = _latest_grid(_engine, "grid_projects",
                      "name, alias, category, voltage, capacity_mw, length_km, start_prov, start_station,"
                      " end_prov, end_station, status, source, snapshot_label")
    out = []
    for r in df.astype(object).where(pd.notna(df), None).to_dict("records"):
        out.append(dict(r, capacity_mw=_f(r["capacity_mw"]), length_km=_f(r["length_km"])))
    return out


@st.cache_data(ttl=3600)
def _outlooks(pairs: tuple, as_of: date, history: pd.DataFrame, mtm: pd.DataFrame,
              corr: pd.DataFrame) -> dict:
    return {p: ic_fc.corridor_outlook(p[0], p[1], as_of, history, mtm, corr) for p in pairs}


def _clear_ic_caches() -> None:
    # Targeted clear — st.cache_data.clear() would nuke every price cache for
    # all sessions on what is a small staging-table change.
    _trades.clear()
    _channels.clear()
    _interprov_flow.clear()
    _exchange_monthly.clear()
    _contract_prices.clear()
    _spot_monthly_avg.clear()
    _agreements.clear()
    _maintenance.clear()
    _price_history.clear()
    _mtm.clear()
    _contract.clear()
    _grid_capacity.clear()
    _grid_projects.clear()
    _outlooks.clear()


def _upload_section(conn) -> None:
    with st.expander("数据上传 (Data Upload)", expanded=False):
        f1 = st.file_uploader("华东跨省数据汇总.xlsx (2026)", type=["xlsx"], key="ic_up_hd")
        if f1 and st.button("导入华东汇总", key="ic_btn_hd"):
            fp = ic_ingest.file_fingerprint(f1.name, f1.size)
            if st.session_state.get("ic_fp_hd") == fp:
                st.info("同一文件已导入过（指纹一致），跳过。")
            else:
                rows = ic_ingest.parse_huadong(f1, year=2026)
                n = ic_ingest.replace_trades(conn, rows, fp)
                st.session_state["ic_fp_hd"] = fp
                _clear_ic_caches()
                st.success(f"已导入 {n} 笔交易（全量替换）。")
        f2 = st.file_uploader("跨区组织交易情况.xlsx (2025全年)", type=["xlsx"], key="ic_up_kj")
        label = st.text_input("快照标签 snapshot label", value="2025-full", key="ic_snap_label")
        if f2 and st.button("导入跨区组织", key="ic_btn_kj"):
            rows = []
            for sheet in ("中长期", "上海"):
                rows += ic_ingest.parse_mlt_snapshot(f2, sheet=sheet)
            n = ic_ingest.replace_snapshot(conn, label, rows)
            _clear_ic_caches()
            st.success(f"已导入 {n} 行到快照 {label}。")
        if st.button("重建通道注册表 (reseed channels)", key="ic_btn_seed"):
            n = ic_ingest.upsert_channels(conn, get_channels())
            _clear_ic_caches()
            st.success(f"通道注册表已重建：{n} 回。")
        f3 = st.file_uploader("检修计划 (发输变电设备检修计划, PDF/xlsx)", type=["pdf", "xlsx"],
                              key="ic_up_mw")
        if f3 and st.button("导入检修计划", key="ic_btn_mw"):
            fp = ic_ingest.file_fingerprint(f3.name, f3.size)
            if st.session_state.get("ic_fp_mw") == fp:
                st.info("同一文件已导入过（指纹一致），跳过。")
            else:
                rows = (ic_ingest.parse_maintenance_pdf(f3) if f3.name.lower().endswith(".pdf")
                        else ic_ingest.parse_maintenance_xlsx(f3))
                n = ic_ingest.replace_maintenance(conn, fp, rows)
                st.session_state["ic_fp_mw"] = fp
                _clear_ic_caches()
                st.success(f"已导入 {n} 条检修窗口（全量替换）。")


def _line_card(m: dict) -> None:
    """Detail card for a clicked line: channel dict (physical view, has 'gw')
    or flow dict (flows view, has 'send'/'recv'). Same _panel styling."""
    if st.button("返回 (reset)", key="ic_line_reset"):
        st.session_state["ic_sel_line"] = None
        st.rerun()
    if "gw" in m:  # physical channel
        st.markdown(f"**{m['kv']} {m['name']}** — {m['gw']:g} GW · {m['category']}  ")
        st.caption(f"{m['send']}({m['send_prov']}) → {m['recv']}({m['recv_prov']}) · "
                   f"{m['commissioned']}投运")
        st.caption(f"2026成交 {m.get('vol_gwh') or 0:,.0f} GWh"
                   + (f" · 落地 {m['land']:,.0f} 元/MWh" if m.get("land") else ""))
        if m.get("note"):
            st.caption(m["note"])
    else:  # trade-flow arc
        st.markdown(f"**{m['send']} → {m['recv']}** — {m.get('vol_gwh') or 0:,.0f} GWh · "
                    f"{m.get('trades') or 0}笔  ")
        parts = [f"落地 {m['land']:,.0f}" if m.get("land") else None,
                 f"上网 {m['sendp']:,.0f}" if m.get("sendp") else None,
                 f"通道费 {m['fee']:,.0f}" if m.get("fee") else None]
        st.caption(" · ".join(p for p in parts if p) + " 元/MWh" if any(parts) else "价格无数据")
        if m.get("channels"):
            st.caption(f"通道: {', '.join(m['channels'])}")
        if m.get("send_raws"):
            st.caption(f"送出方: {', '.join(m['send_raws'])}")


def _panel(selected: str | None, line: dict | None, channels: list[dict], agg: dict) -> None:
    if line:
        _line_card(line["meta"])
        return
    if not selected:
        st.caption("点击省份查看其连接的通道与容量；点击通道线查看明细。")
        top = sorted(channels, key=lambda c: -c["gw"])[:8]
        for c in top:
            a = agg.get(c["name"], {})
            st.markdown(f"**{c['kv']} {c['name']}** — {c['gw']:g} GW  ")
            st.caption(f"{c['send']}({c['send_prov']}) → {c['recv']}({c['recv_prov']}) · {c['category']} · "
                       f"2026成交 {a.get('vol_gwh', 0):,.0f} GWh"
                       + (f" · 落地 {a['land']:,.0f} 元/MWh" if a.get("land") else ""))
        return
    out = [c for c in channels if c["send_prov"] == selected]
    inc = [c for c in channels if c["recv_prov"] == selected]
    if st.button("返回 (reset)", key="ic_panel_reset"):
        st.session_state["ic_sel_prov"] = None
        st.session_state["ic_sel_line"] = None
        st.rerun()
    st.markdown(f"**{selected}** — 送出 {len(out)} 回 · 受入 {len(inc)} 回 · "
                f"合计 {sum(c['gw'] for c in out + inc):.1f} GW")
    for c in out + inc:
        a = agg.get(c["name"], {})
        st.markdown(f"**{c['kv']} {c['name']}** — {c['gw']:g} GW · {c['category']}  ")
        st.caption(f"{c['send']} → {c['recv']} · {c['commissioned']}投运 · "
                   f"2026成交 {a.get('vol_gwh', 0):,.0f} GWh"
                   + (f" · 落地 {a['land']:,.0f} 元/MWh" if a.get("land") else ""))


def _nd(v):
    # uniform str output: mixed float+str columns crash Arrow's
    # st.dataframe serializer (falls back noisily). String-formatted keeps
    # the explicit 无数据 marker AND serializes clean.
    return "无数据" if v is None else f"{v:,.1f}"


def _mw_channel(equip: str, channels: list[dict]):
    """equipment → channel matching: channel name or converter-station name in equipment text."""
    hits = [c["name"] for c in channels
            if c["name"] in equip or c["send"] in equip or c["recv"] in equip]
    return "、".join(hits) if hits else None


def _derate_hours(mw: list[dict], channels: list[dict], as_of: date) -> dict[str, float]:
    """channel name → maintenance-window hours overlapping [as_of, year end]."""
    year_end = date(as_of.year, 12, 31)
    derate: dict[str, float] = {}
    for w in mw:
        ch = _mw_channel(w["equipment"], channels)
        if not ch:
            continue
        s = max(pd.to_datetime(w["outage_start"]).date(), as_of)
        e = min(pd.to_datetime(w["outage_end"]).date(), year_end)
        if e >= s:
            for name in ch.split("、"):
                derate[name] = derate.get(name, 0.0) + (e - s).days * 24
    return derate


def _read_snapshot(conn, label: str) -> list[dict]:
    return pd.read_sql("SELECT * FROM staging.interconnector_mlt_snapshot WHERE snapshot_label = %s",
                       conn, params=(label,)).to_dict("records")


# ── 总览: national matrix ────────────────────────────────────────────────────

_MX_CLICK_JS = ("function(p) { return {componentType: p.componentType, "
                "value: (p.data && p.data.value) ? p.data.value : (p.value === undefined ? null : p.value), "
                "_ts: Date.now()}; }")
_MODES = {"成交量": "volume", "落地价": "landed", "价差": "spread"}


def _matrix(cells: list[dict], connected: set[tuple], outlooks: dict) -> None:
    st.subheader("全国矩阵 送端 × 受端")
    traded = {(c["send"], c["recv"]) for c in cells}
    recvs = {c["recv"] for c in cells}
    # grey = physically connected (registry + grid snapshot) but untraded; limited to the
    # receivers with trade data so the matrix stays one column per 华东 receiver.
    grey = {p for p in connected - traded if p[1] in recvs}
    mode = st.radio("着色", list(_MODES), horizontal=True, key="ic_mx_mode")
    if _MODES[mode] == "spread":
        cells = [dict(c, spread=(outlooks[(c["send"], c["recv"])]["next_month"]["spread"]["p50"]
                                 if outlooks else None))
                 for c in cells]
    opts = ic_views.matrix_options(cells, grey, _MODES[mode])
    # ECharts heatmap does not draw null-valued items, so the grey connected cells would be
    # invisible: move them to their own uncoloured series, keep visualMap on the traded one,
    # and round labels to whole GWh / 元/MWh.
    ser = opts["series"][0]
    greys = [d["value"][:2] + [0] for d in ser["data"] if isinstance(d, dict)]
    ser["data"] = [[x, y, None if v is None else round(v)]
                   for x, y, v in (d for d in ser["data"] if isinstance(d, list))]
    opts["visualMap"]["seriesIndex"] = 0
    if greys:
        opts["series"].append({"type": "heatmap", "name": "相连未成交", "data": greys,
                               "itemStyle": {"color": ic_views.GREY}, "label": {"show": False}})
    opts["xAxis"]["triggerEvent"] = True
    opts["yAxis"]["triggerEvent"] = True
    senders = opts["yAxis"]["data"]
    st.caption("单位：成交量 GWh · 落地价/价差 元/MWh（价差 = 下月 P50，受端 − 送端 − 通道费）。"
               "灰色 = 物理相连但 2026 无成交。点击行名/单元格选送端，点击列名选受端。")
    res = st_echarts(options=opts, events={"click": _MX_CLICK_JS},
                     height=f"{120 + 26 * len(senders)}px", key="ic_matrix")
    evt = res.get("chart_event") if isinstance(res, dict) else None
    if evt and evt.get("_ts") and evt["_ts"] != st.session_state.get("ic_mx_last_ts"):
        st.session_state["ic_mx_last_ts"] = evt["_ts"]
        ct, val = evt.get("componentType"), evt.get("value")
        sel = None
        if ct == "yAxis" and isinstance(val, str):
            sel = (val, "送出")
        elif ct == "xAxis" and isinstance(val, str):
            sel = (val, "受入")
        elif ct == "series" and isinstance(val, list) and len(val) >= 2:
            sel = (senders[int(val[1])], "送出")
        if sel:  # set before the cockpit widgets are instantiated below
            st.session_state["ic_prov"], st.session_state["ic_dir"] = sel


# ── 总览: province cockpit ───────────────────────────────────────────────────

def _band_text(b: dict) -> str:
    if b["p50"] is None:
        return "无数据"
    s = f"{b['p50']:,.0f}"
    if b["p10"] is not None:
        s += f" [{b['p10']:,.0f}–{b['p90']:,.0f}]"
    return s + (f" · {b['label']}" if b["label"] else "")


def _price_series(df: pd.DataFrame, prov: str, col: str) -> pd.DataFrame:
    sub = df[df["province"] == prov] if len(df) else df
    return (sub[["month", col]].rename(columns={col: "price"}).dropna().sort_values("month")
            if len(sub) else pd.DataFrame(columns=["month", "price"]))


def _cockpit(engine, channels, connected, cells, corr, trades, snap, outlooks, derate, as_of, tw) -> None:
    """as_of = today (forecast horizons); tw = monthly.trade_window (trade-based stats)."""
    st.subheader("省份驾驶舱")
    st.caption(f"交易数据截至 {tw['last_month']:%Y-%m}")
    provs = sorted({c["send"] for c in cells} | {c["recv"] for c in cells}
                   | {p for pair in connected for p in pair})
    if st.session_state.get("ic_prov") not in provs:
        vol = {}
        for c in cells:
            vol[c["send"]] = vol.get(c["send"], 0) + (c["vol_gwh"] or 0)
        st.session_state["ic_prov"] = max(vol, key=vol.get)
    k1, k2, k3 = st.columns([2, 1, 2])
    prov = k1.selectbox("省份", provs, key="ic_prov")
    direction = k2.radio("视角", ["送出", "受入"], horizontal=True, key="ic_dir")
    send_view = direction == "送出"
    side, other = ("send", "recv") if send_view else ("recv", "send")
    rel = sorted((c for c in cells if c[side] == prov), key=lambda c: -(c["vol_gwh"] or 0))
    partners = [c[other] for c in rel]
    if partners and st.session_state.get("ic_cp") not in partners:
        st.session_state["ic_cp"] = partners[0]
    cp = k3.selectbox("对手方（价格/价差）", partners, key="ic_cp") if partners else None
    pair = ((prov, cp) if send_view else (cp, prov)) if cp else None

    # Q4 headroom over the province's registry channels
    # registry channels touching prov + channels named in its trades (锡盟/蒙西/蒙东 ↔ 内蒙古)
    prov_ch = ic_conn.province_channels(prov, channels, cells)
    hr = ic_head.forward_headroom(prov_ch, ic_monthly.channel_monthly(trades), derate, tw["as_of"])
    rem_own, n_own, n_own_hist = ic_conn.own_remaining_gwh(prov, send_view, prov_ch, hr)
    for c, h in zip(prov_ch, hr):   # relay/shared channels: drawn, labelled, not in the KPI
        h["shared"] = not ic_conn.is_own_channel(prov, send_view, c)

    # KPI strip — trade stats on the trade-data year (tw), not the calendar year
    ytd = corr[(corr[side] == prov) & corr["month"].map(
        lambda m: m.year == tw["year"] and m < tw["delivered_before"])]
    pkey, plabel = ("sendp", "上网VWAP") if send_view else ("land", "落地VWAP")
    priced = [(c[pkey], c["vol_gwh"]) for c in rel if c[pkey] is not None and c["vol_gwh"]]
    vwap = sum(p * v for p, v in priced) / sum(v for _, v in priced) if priced else None
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("已交割 YTD (GWh)", f"{float(ytd['vol_gwh'].sum()):,.0f}",
              f"全年已签 {sum(c['vol_gwh'] or 0 for c in rel):,.0f} GWh", delta_color="off")
    m2.metric(f"{plabel} (元/MWh)", _nd(vwap))
    m3.metric("剩余能力 BoY (GWh)", f"{rem_own:,.0f}" if rem_own is not None else "无数据",
              f"本省始发/落地通道合计 · {n_own} 回 · {n_own_hist} 回有历史"
              f"（另 {len(prov_ch) - n_own} 回经由/共享不计）", delta_color="off")
    if pair and outlooks is None:
        m4.metric(f"下月价差 P50 ({pair[0]}→{pair[1]})", "无数据", "价格数据暂不可用", delta_color="off")
    elif pair:
        nm = outlooks[pair]["next_month"]
        sp = nm["spread"]
        unpriced_sender = nm["send"]["label"] == "无预测"
        m4.metric(f"下月价差 P50 ({pair[0]}→{pair[1]})",
                  "无数据" if unpriced_sender or sp["p50"] is None else f"{sp['p50']:,.0f}",
                  None if unpriced_sender or sp["p50"] is None else
                  (f"P10–P90 {sp['p10']:,.0f}–{sp['p90']:,.0f}" if sp["p10"] is not None
                   else sp["label"] or None), delta_color="off")
    else:
        m4.metric("下月价差 P50", "无数据", "无成交对手方", delta_color="off")

    left, right = st.columns(2)
    with left:
        st.caption("流向 Q1 — 2026 成交 GWh（送出方 → 省 → 通道 → 对手省）")
        if rel:
            st_echarts(options=ic_views.sankey_options(cells, prov, side),
                       height="420px", key="ic_sankey")
        else:
            st.info(f"{prov} 无 2026 {direction}成交。")
        # Q2 capacity mix of the sending side
        mix_prov = prov if send_view else cp
        cap_rows, vint = _grid_capacity(engine)
        if not cap_rows:
            st.info("网架/装机快照未导入 — 请在「数据与假设」加载。")
        elif mix_prov:
            mo = ic_views.capacity_mix_options(cap_rows, vint, mix_prov)
            if mo["series"][0]["data"]:
                st_echarts(options=mo, height="300px", key="ic_capmix")
                st.caption(f"装机结构（非交易电量结构），第三方快照 · {ic_grid.SOURCE_URL}")
            else:
                st.caption(f"快照无 {mix_prov} 装机数据。")
        if pair:
            pr = [r for r in snap if not r["is_subtotal"] and r["send_prov"] == pair[0]
                  and r["recv_prov"] == pair[1] and r["volume_100m_kwh"] is not None]
            green = [r for r in pr if r["trade_type"] == "省间绿电交易（市场化交易）"]
            if green:
                tot = sum(float(r["volume_100m_kwh"]) for r in pr)
                gv = sum(float(r["volume_100m_kwh"]) for r in green)
                prem = [g for g in ic_data.green_premium(snap)
                        if g["send"] == pair[0] and g["recv"] == pair[1]]
                st.caption(f"2025 绿电占比 {pair[0]}→{pair[1]}: {100 * gv / tot:.0f}%"
                           f"（{gv * 100:,.0f}/{tot * 100:,.0f} GWh）"
                           + (" · 绿电溢价 " + ", ".join(f"{g['channel'] or '—'} {g['premium']:+.1f} 元/MWh"
                                                      for g in prem) if prem else ""))
        conn_partners = (ic_conn.channel_partners(prov, prov_ch)
                         | ({r for s, r in connected if s == prov} if send_view
                            else {s for s, r in connected if r == prov})) - set(partners) - {prov}
        st.caption("物理相连但 2026 无成交（注册表 + 网架快照）: "
                   + ("、".join(sorted(conn_partners)) if conn_partners else "无"))
    with right:
        price_err = None
        if pair and outlooks is not None:
            try:
                hist, mtm, con = _price_history(engine), _mtm(engine), _contract(engine)
            except Exception as e:   # DB down: keep the rest of the cockpit alive
                price_err = e
        if not pair:
            st.info("无成交对手方 — 无价格图。")
        elif outlooks is None or price_err is not None:
            st.warning(f"价格数据暂不可用：{price_err or '价格加载失败'}")
        else:
            s, r = pair
            sz, rz = ic_prices.price_zone(s), ic_prices.price_zone(r)
            pc = corr[(corr["send"] == s) & (corr["recv"] == r)]
            history = {
                "receiving": _price_series(hist, rz, "price"),
                "sending": _price_series(hist, sz, "price"),
                "landed": (pc[["month", "land"]].rename(columns={"land": "price"}).dropna()
                           if len(pc) else pd.DataFrame(columns=["month", "price"])),
                "contract_recv": _price_series(con, rz, "contract"),
                "contract_send": _price_series(con, sz, "contract"),
                "mtm": mtm[mtm["province"] == rz] if len(mtm) else mtm,
            }
            o = outlooks[pair]
            st.caption(f"价格 Q3 — {s}→{r}（元/MWh，月度 RT 均价；" +
                       (f"锡盟按蒙西定价；" if "锡盟" in pair else "") + "实线历史，虚线预测 P50，阴影 P10–P90）")
            st.plotly_chart(ic_views.price_figure(history, o, as_of), use_container_width=True)
            src = {p: (hist[hist["province"] == p]["source"].iloc[0]
                       if len(hist) and (hist["province"] == p).any() else "无数据") for p in (rz, sz)}
            st.caption(f"价格源: 受端 {rz}={src[rz]} · 送端 {sz}={src[sz]} · "
                       + (f"基差 {o['basis']:+,.0f} 元/MWh (n={o['basis_n']} 月)"
                          if o["basis"] is not None else "无基差"))
            names = {"next_month": "下月", "boy": "年内", "next_year": "次年"}
            unpriced = {k: o[k]["send"]["label"] == "无预测" for k in names}
            st.dataframe(pd.DataFrame([{
                "期限": names[k],
                "受端": _band_text(o[k]["recv"]), "送端": _band_text(o[k]["send"]),
                "落地": _band_text(o[k]["landed"]),
                "价差": "无数据" if unpriced[k] else _band_text(o[k]["spread"]),
                "通道费": _nd(o[k]["fee"])} for k in names]),
                use_container_width=True, hide_index=True)

    st.caption(f"剩余能力 Q4 — 容量 × 剩余小时 × {tw['year']} 已交割月最佳利用率 − 已签远期 − 检修降额。"
               "KPI 仅合计本省始发/落地通道；「经由/共享」通道照常绘制但不计入。"
               "成交量口径为交易代理，非物理潮流；物理容量 ≠ 可交易容量 (ATC)。")
    if hr:
        st_echarts(options=ic_views.headroom_options(hr), height=f"{90 + 34 * len(hr)}px",
                   key="ic_headroom")
    else:
        st.caption(f"注册表无 {prov} {direction}通道。")


# ── 总览: topology map (former S1) ──────────────────────────────────────────

def _topology(channels, agg, trades, focus: str | None) -> None:
    # follow the cockpit province: re-focus the map when it changes
    if focus and st.session_state.get("ic_map_focus") != focus:
        st.session_state["ic_map_focus"] = focus
        st.session_state["ic_sel_prov"] = focus
        st.session_state["ic_sel_line"] = None
    view = st.radio("视图", ["物理通道", "交易流向"], horizontal=True, key="ic_view")
    col_map, col_panel = st.columns([2, 1])
    with col_map:
        if view == "物理通道":
            opts = ic_topo.physical_options(channels, agg, st.session_state.get("ic_sel_prov"))
        else:
            if not trades:
                st.info(_NO_TRADES)
                opts = ic_topo.physical_options(channels, agg, None)
            else:
                coords = _flow_coords()
                flows = ic_data.aggregate_flows(trades)
                # flows_options only colors receivers in RECV_COLORS — surface
                # any new receiver so an upload never silently drops flows.
                dropped_recv = sorted({f["recv"] for f in flows} - set(ic_topo.RECV_COLORS))
                if dropped_recv:
                    st.warning(f"以下受端无配色，流向图未显示：{', '.join(dropped_recv)}"
                               " — 请在 topology.RECV_COLORS 中补充。")
                # Defensive: anchors without map coords (e.g. 蒙西) would KeyError
                # inside flows_options — drop them and say so.
                dropped = sorted({a for f in flows for a in (f["send"], f["recv"])
                                  if a not in coords})
                flows = [f for f in flows if f["send"] in coords and f["recv"] in coords]
                if dropped:
                    st.caption(f"以下锚点缺地图坐标，流向图未包含：{', '.join(dropped)}")
                st.caption("受端配色仅覆盖 江苏/上海/浙江/福建。")
                opts = ic_topo.flows_options(flows, coords)
        result = st_echarts(options=opts, map=Map("china", _geo()),
                            events={"click": _CLICK_JS}, height="640px", key="ic_map")
        evt = result.get("chart_event") if isinstance(result, dict) else None
        if evt and evt.get("_ts") and evt["_ts"] != st.session_state.get("ic_last_evt_ts"):
            st.session_state["ic_last_evt_ts"] = evt["_ts"]   # dedup persistent state
            if evt.get("componentType") == "geo" and evt.get("name"):
                prov = _short(evt["name"])
                if prov != st.session_state.get("ic_sel_prov"):
                    st.session_state["ic_sel_prov"] = prov
                    st.session_state["ic_sel_line"] = None
                    st.rerun()
            elif evt.get("seriesType") == "lines" and evt.get("meta"):
                sel = {"view": view, "meta": evt["meta"]}
                if sel != st.session_state.get("ic_sel_line"):
                    st.session_state["ic_sel_line"] = sel
                    st.rerun()
    with col_panel:
        line = st.session_state.get("ic_sel_line")
        if line and line.get("view") != view:   # stale selection from the other view
            line = None
        _panel(st.session_state.get("ic_sel_prov"), line, channels, agg)


# ── 总览: detail expanders (former S1–S5 tables, logic unchanged) ────────────

def _sec_channel_detail(channels, agg) -> None:
    st.dataframe(pd.DataFrame([{
        "通道": c["name"], "送出": f"{c['send']} ({c['send_prov']})",
        "受入": f"{c['recv']} ({c['recv_prov']})", "类别": c["category"],
        "电压": c["kv"], "容量GW": c["gw"], "投运": c["commissioned"],
        "2026成交GWh": agg.get(c["name"], {}).get("vol_gwh", 0),
        "加权落地价": agg.get(c["name"], {}).get("land"),
        "备注": c["note"]} for c in sorted(channels, key=lambda x: -x["gw"])]),
        use_container_width=True, hide_index=True)


def _sec_trade_browser(trades) -> None:
    if not trades:
        st.info("尚未导入华东跨省数据汇总。")
        return
    all_recv = sorted({t["recv_province"] for t in trades})
    all_send = sorted({t["send_anchor"] for t in trades})
    all_ch = sorted({c for t in trades
                     for c in (t["channel_1"], t["channel_2"], t["channel_3"]) if c})
    all_period = sorted({t["period_type"] for t in trades if t.get("period_type")})
    all_months = sorted({t["month_start"] for t in trades})
    f1, f2, f3 = st.columns(3)
    sel_recv = f1.multiselect("受入省", all_recv, default=all_recv, key="ic_mlt_recv")
    sel_send = f2.multiselect("送出方", all_send, default=all_send, key="ic_mlt_send")
    sel_ch = f3.multiselect("通道", all_ch, default=all_ch, key="ic_mlt_ch")
    f4, f5 = st.columns(2)
    sel_period = f4.multiselect("期间类型", all_period, default=all_period, key="ic_mlt_period")
    sel_months = f5.select_slider("月份范围", options=all_months,
                                  value=(all_months[0], all_months[-1]),
                                  format_func=lambda d: str(d)[:7], key="ic_mlt_months")
    ft = ic_data.filter_trades(trades, recv=sel_recv, send=sel_send, channels=sel_ch,
                               months=sel_months, periods=sel_period)
    if not ft:
        st.info("筛选结果为空。")
        return
    st.dataframe(pd.DataFrame([{
        "起始月": str(t["month_start"])[:7], "期间": t.get("period_type"),
        "送出": t["send_raw"], "受入": t["recv_province"],
        "通道": " / ".join(c for c in (t["channel_1"], t["channel_2"], t["channel_3"]) if c),
        "校核后电量MWh": t["vol_post_mwh"], "上网价(元/MWh)": t["send_price"],
        "落地价(元/MWh)": t["land_price"], "通道费(元/MWh)": t["channel_fee"]}
        for t in ft]), use_container_width=True, hide_index=True)
    import plotly.express as px
    pv = ic_data.monthly_volume_by_recv(ft)
    if not pv.empty:
        mpv = pv.reset_index().melt(id_vars="m", var_name="recv", value_name="gwh")
        st.plotly_chart(px.bar(mpv, x="m", y="gwh", color="recv", barmode="stack",
                               labels={"m": "", "gwh": "月度电量 GWh", "recv": "受入省"}),
                        use_container_width=True)
    sdf = pd.DataFrame([t for t in ft
                        if t["send_price"] is not None and t["land_price"] is not None])
    if not sdf.empty:
        fig_s = px.scatter(sdf, x="send_price", y="land_price", size="vol_post_mwh",
                           color="recv_province",
                           labels={"send_price": "上网价 元/MWh", "land_price": "落地价 元/MWh",
                                   "recv_province": "受入省"})
        lo = float(min(sdf["send_price"].min(), sdf["land_price"].min()))
        hi = float(max(sdf["send_price"].max(), sdf["land_price"].max()))
        fig_s.add_shape(type="line", x0=lo, y0=lo, x1=hi, y1=hi,
                        line=dict(dash="dash", color="#9aa6b5"))
        fig_s.add_annotation(x=hi, y=hi, text="通道费", showarrow=False,
                             xanchor="right", yanchor="bottom",
                             font=dict(size=11, color="#5b6675"))
        st.plotly_chart(fig_s, use_container_width=True)
    jr = [t for t in ft if t.get("jingrong_price") is not None]
    if jr:
        st.caption("景融 vs 落地 (元/MWh)")
        st.dataframe(pd.DataFrame([{
            "起始月": str(t["month_start"])[:7], "受入": t["recv_province"],
            "送出": t["send_raw"],
            "景融电量MWh": t["jingrong_vol_mwh"], "景融价": t["jingrong_price"],
            "落地价": t["land_price"],
            "景融-落地": (round(t["jingrong_price"] - t["land_price"], 1)
                         if t["land_price"] is not None else None)} for t in jr]),
            use_container_width=True, hide_index=True)
    else:
        st.info("筛选结果中无景融量价数据。")


def _sec_boy(channels, agg) -> None:
    st.caption("成交量口径：通道成交电量（华东跨省数据汇总）为交易代理，非调度口径物理潮流；"
               "物理容量 ≠ 可交易容量（ATC 需扣除配套优先/中长期/保供/安全约束）。")
    boy = ic_data.balance_of_year(channels, agg, date.today())
    st.dataframe(pd.DataFrame([{
        "通道": b["name"], "容量GW": b["gw"], "年能力GWh": b["capability_gwh"],
        "2026成交GWh": b["traded_gwh"], "利用率%": b["utilization_pct"],
        "剩余小时": b["remaining_hours"], "剩余能力GWh": b["remaining_capability_gwh"]}
        for b in boy]), use_container_width=True, hide_index=True)


def _sec_benchmark(conn, trades) -> None:
    st.caption("2025 MLT = 跨区组织快照实测；2026 MLT = 华东汇总实测。"
               "现货分量按各通道 MLT 电量占比从全国省间现货总量分摊（假设，无通道级现货披露）。"
               "YoY = 2026 YTD × 12/9 年化 ÷ 2025 全年（MLT+现货分摊）。")
    _snap_label_bm = st.session_state.get("ic_snap_label", "2025-full")
    snap_bm = _read_snapshot(conn, _snap_label_bm)
    spot_tot = pd.read_sql(
        "SELECT EXTRACT(year FROM report_date)::int AS y, SUM(total_vol_100gwh)*100 AS gwh"
        " FROM staging.spot_interprov_flow GROUP BY 1", conn)
    spot_by_year = {int(r["y"]): float(r["gwh"] or 0) for _, r in spot_tot.iterrows()}
    if snap_bm:
        bm = ic_data.benchmark_per_channel(snap_bm, trades,
                                           spot_by_year.get(2025, 0.0), spot_by_year.get(2026, 0.0))
        st.dataframe(pd.DataFrame([{
            "通道": b["channel"], "2025MLT(GWh)": f"{b['mlt_2025_gwh']:,.0f}",
            "2025现货分摊(GWh)": f"{b['spot_2025_gwh']:,.0f}",
            "2025合计(GWh)": f"{b['total_2025_gwh']:,.0f}",
            "2026MLT-YTD(GWh)": f"{b['mlt_2026_gwh']:,.0f}",
            "2026现货分摊(GWh)": f"{b['spot_2026_gwh']:,.0f}",
            "YoY(年化)": (f"{(b['mlt_2026_gwh']*12/9 + b['spot_2026_gwh']*12/9) / b['total_2025_gwh']:.2f}x"
                          if b["total_2025_gwh"] > 0 else "—")} for b in bm]),
            use_container_width=True, hide_index=True)
    else:
        st.info(f"快照 {_snap_label_bm} 无数据 — 基准表需 2025 跨区组织数据。")


def _sec_maintenance(mw, channels) -> None:
    if not mw:
        st.info("未导入检修计划 — 在「数据与假设」导入发输变电设备检修计划 (PDF/xlsx)。")
        return
    derate = _derate_hours(mw, channels, date.today())
    if derate:
        gw_by_name = {c["name"]: c["gw"] for c in channels}
        st.caption("命中通道的检修窗口 — 剩余能力按降额修正（剩余能力 − 降额GWh = 检修重叠小时 × 容量）。")
        st.dataframe(pd.DataFrame([{
            "通道": n, "容量GW": gw_by_name.get(n),
            "检修重叠h": f"{h:,.0f}", "降额GWh": f"{h * gw_by_name.get(n, 0):,.1f}"}
            for n, h in sorted(derate.items(), key=lambda x: -x[1])]),
            use_container_width=True, hide_index=True)
    else:
        st.caption("检修窗口未命中已注册通道（多为区域交流设备）。")
    # Streamlit forbids nested expanders — the full list is behind a toggle instead.
    if st.toggle(f"全部检修窗口 ({len(mw)} 条)", key="ic_mw_all"):
        st.dataframe(pd.DataFrame([{
            "单位": w["unit"], "电压kV": w["voltage_kv"], "设备": w["equipment"],
            "停电": str(w["outage_start"])[:10], "送电": str(w["outage_end"])[:10],
            "命中通道": _mw_channel(w["equipment"], channels) or "—"} for w in mw]),
            use_container_width=True, hide_index=True)


def _sec_a5(conn) -> None:
    dr = st.date_input("日期范围", value=(date(2026, 1, 1), date.today()), key="ic_a5_range")
    if not (isinstance(dr, tuple) and len(dr) == 2):
        return
    rows = _interprov_flow(conn, dr[0], dr[1])
    trend = ic_data.daily_interprov_trend(rows)
    if trend.empty:
        st.info("所选时段无省间现货数据。")
        return
    import plotly.express as px
    # 最高均价 (solid) / 最低均价 (dashed) are distinct bands per direction
    # — same split as the Inter-Provincial Flow tab, never blended. The
    # dash map is pinned: appearance-order assignment inverts on real data.
    bands = ic_data.price_bands(trend)
    fig = px.line(bands, x="report_date", y="price_yuan_kwh",
                  color="direction", line_dash="metric_type",
                  line_dash_map={"最高均价": "solid", "最低均价": "dash"},
                  labels={"report_date": "", "price_yuan_kwh": "均价 元/kWh",
                          "direction": "", "metric_type": ""})
    st.plotly_chart(fig, use_container_width=True)
    vol = trend[trend["metric_type"] == "最高均价"]  # volume only on 最高均价 rows
    fig2 = px.bar(vol, x="report_date", y="total_vol_100gwh", color="direction",
                  labels={"report_date": "", "total_vol_100gwh": "总电量 亿kWh", "direction": ""})
    st.plotly_chart(fig2, use_container_width=True)

    share, dropped_provs = ic_data.province_share_table(rows)
    if share:
        st.caption("省份占比 — 所选区间日报披露占比的均值 (%)")
        st.dataframe(pd.DataFrame([{
            "方向": s["direction"], "省份": s["province"],
            "平均占比%": s["avg_share"], "披露天数": s["days"]} for s in share]),
            use_container_width=True, hide_index=True)
        if dropped_provs:
            st.caption(f"已剔除日报源文件中的异常省份名（源文件笔误，未并入任何省份）: {', '.join(dropped_provs)}")
    else:
        st.info("所选时段无省份占比披露。")
    dts = ic_data.day_type_split(trend)
    if dts:
        st.caption("日类型拆分 (最高均价口径：均价按电量加权，电量单位亿kWh)")
        st.dataframe(pd.DataFrame([{
            "方向": d["direction"], "日类型": d["day_type"],
            "均价(元/kWh)": d["avg_price"], "总电量(亿kWh)": d["total_vol_100gwh"],
            "天数": d["days"]} for d in dts]),
            use_container_width=True, hide_index=True)
    chg = pd.DataFrame([r for r in rows
                        if r.get("price_chg_pct") is not None
                        and r.get("metric_type") == "最高均价"])
    if not chg.empty:
        fig_c = px.histogram(chg, x="price_chg_pct", color="direction", nbins=40,
                             barmode="overlay", opacity=0.7,
                             labels={"price_chg_pct": "日环比 % (最高均价)", "direction": ""})
        st.plotly_chart(fig_c, use_container_width=True)


def _sec_a4(trades, snap) -> None:
    snap_label = st.text_input("历史快照标签", value="2025-full", key="ic_snap_read")
    if not snap:
        st.info(f"快照 {snap_label} 无数据 — 请在「数据与假设」导入跨区组织交易情况。")
        return
    st.markdown("**A4 交易结构对比 (2025快照 vs 2026)**")
    st.caption("快照原始单位为亿kWh，下表统一换算为 GWh (×100)；2026交易为 MWh→GWh。")
    tt = ic_data.snapshot_price_by_trade_type(snap)
    st.caption("按交易类型 — 2025快照 (落地均价按电量加权)")
    st.dataframe(pd.DataFrame([{
        "交易类型": r["trade_type"], "电量GWh(2025快照)": r["vol_gwh"],
        "落地均价(元/MWh)": _nd(r["landing_price"])} for r in tt]),
        use_container_width=True, hide_index=True)
    c_a4a, c_a4b = st.columns(2)
    if trades:
        yoy_ch = ic_data.yoy_volume_compare(snap, trades, "channel")
        yoy_pair = ic_data.yoy_volume_compare(snap, trades, "pair")
        with c_a4a:
            st.caption("按通道 YoY (GWh) — 仅两侧均有的通道；2026为成交量口径，串联交易全额计入每回通道")
            if yoy_ch:
                st.dataframe(pd.DataFrame([{
                    "通道": r["label"], "2025快照GWh": r["vol_2025_gwh"],
                    "2026GWh": r["vol_2026_gwh"]} for r in yoy_ch]),
                    use_container_width=True, hide_index=True)
            else:
                st.info("快照与2026交易无共同通道。")
        with c_a4b:
            st.caption("按省对 YoY (GWh) — 仅两侧均有的省对")
            if yoy_pair:
                st.dataframe(pd.DataFrame([{
                    "省对": r["label"], "2025快照GWh": r["vol_2025_gwh"],
                    "2026GWh": r["vol_2026_gwh"]} for r in yoy_pair]),
                    use_container_width=True, hide_index=True)
            else:
                st.info("快照与2026交易无共同省对。")
    else:
        st.caption("2026交易未导入 — 仅显示2025快照结构 (GWh)。")
        with c_a4a:
            st.dataframe(pd.DataFrame([{
                "通道": r["label"], "2025快照GWh": r["vol_gwh"]}
                for r in ic_data.snapshot_volume_by(snap, "channel")]),
                use_container_width=True, hide_index=True)
        with c_a4b:
            st.dataframe(pd.DataFrame([{
                "省对": r["label"], "2025快照GWh": r["vol_gwh"]}
                for r in ic_data.snapshot_volume_by(snap, "pair")]),
                use_container_width=True, hide_index=True)
    gp = ic_data.green_premium(snap)
    st.markdown("**绿电溢价 (2025快照, 市场化绿电 vs 其他市场化)**")
    st.dataframe(pd.DataFrame(gp), use_container_width=True, hide_index=True)


def _a2_compute(conn, trades, snap) -> dict:
    """A2 per-sender obligation rows + the rule/override/mech inputs S5 reuses."""
    rules = ic_data.load_mlt_rules(_REPO / "knowledge" / "interconnectors" / "mlt_contract_requirements.md")
    overrides = ic_ingest.get_pct_overrides(conn)
    emm = _exchange_monthly(conn)
    senders = sorted({t["send_anchor"] for t in trades}
                     | {r["send_prov"] for r in snap if not r["is_subtotal"]})
    flows = ic_data.aggregate_flows(trades) if trades else []
    mech_shares = ic_ingest.get_mech_shares(conn)
    cur_month = date.today().replace(day=1)
    rows = []
    for prov in senders:
        pct, src = ic_data.resolve_mlt_pct(prov, rules, overrides)
        mech = mech_shares.get(prov)
        # T12M windows: table has no ordering guarantee — sort before .tail(12).
        pe = emm[emm["province"] == prov].sort_values("report_month")
        ws = pe["wind_volume_gwh"].fillna(0) + pe["solar_volume_gwh"].fillna(0)
        monthly_map = {m: float(v) for m, v in zip(pe["report_month"], ws)}
        renewable_gwh = float(ws.tail(12).sum()) if not pe.empty else None
        market_gwh = (ic_model.market_renewable(renewable_gwh, mech)
                      if renewable_gwh is not None else None)
        within_gwh = float(pe["medium_longterm_volume_gwh"].fillna(0).tail(12).sum()) if not pe.empty else None
        mlt_price = pe["contract_avg_price_yuan_mwh"].tail(12).mean() if not pe.empty else None
        mlt_price = None if mlt_price is None or pd.isna(mlt_price) else float(mlt_price)
        spot_price = pe["spot_avg_price_yuan_mwh"].tail(12).mean() if not pe.empty else None
        spot_price = None if spot_price is None or pd.isna(spot_price) else float(spot_price)
        exported_gwh = round(sum((t["vol_post_mwh"] or 0) for t in trades
                                 if t["send_anchor"] == prov) / 1000, 1)
        # 要求 = 市场交易新能源电量(扣机制电量) × MLT%
        required_gwh = round(market_gwh * pct / 100, 1) if market_gwh is not None else None
        exposure = (ic_data.recycle_gap(required_gwh, within_gwh, exported_gwh, mlt_price, spot_price)
                    if required_gwh is not None and within_gwh is not None else None)
        fl = [f for f in flows if f["send"] == prov and f["sendp"] is not None and f["vol_gwh"]]
        sendp = (round(sum(f["sendp"] * f["vol_gwh"] for f in fl)
                       / sum(f["vol_gwh"] for f in fl), 1) if fl else None)
        premium = ic_data.speculation_premium(sendp, mlt_price)
        signal = ("无数据" if premium is None else "出口溢价 (export wins)" if premium > 0
                  else "省内溢价 (sell at home)" if premium < 0 else "持平")
        ya_est = ic_data.year_ago_estimate(monthly_map, cur_month) if monthly_map else None
        rows.append(dict(prov=prov, pct=pct, src=src, mech=mech, renewable_gwh=renewable_gwh,
                         market_gwh=market_gwh,
                         within_gwh=within_gwh, exported_gwh=exported_gwh,
                         required_gwh=required_gwh, mlt_price=mlt_price, spot_price=spot_price,
                         exposure=exposure, sendp=sendp, premium=premium, signal=signal,
                         ya_est=ya_est))
    return dict(rows=rows, rules=rules, overrides=overrides, mech_shares=mech_shares)


def _sec_a2(a2, trades) -> None:
    st.caption("义务为省级口径：省内中长期 + 外送中长期 均可履约；"
               "回收风险 = max(0, 要求 − 省内 − 外送) × |中长期价 − 现货价|。"
               "新能源电量为历史实际（远期月份=历史同期估计）；MLT% 与机制占比在「数据与假设」修改。")
    st.dataframe(pd.DataFrame([{
        "省份": r["prov"], "MLT%": r["pct"],
        "机制占比%": (f"{r['mech']:.0f}" if r["mech"] is not None else "待填"),
        "可再生T12M(GWh)": _nd(r["renewable_gwh"]),
        "市场交易电量(GWh)": _nd(r["market_gwh"]),
        "要求(GWh)": _nd(r["required_gwh"]),
        "省内中长期T12M(GWh)": _nd(r["within_gwh"]), "外送(GWh)": _nd(r["exported_gwh"]),
        "中长期均价(元/MWh)": _nd(r["mlt_price"]), "现货均价(元/MWh)": _nd(r["spot_price"]),
        "回收敞口(千元)": _nd(r["exposure"]),
        "上网VWAP(元/MWh)": _nd(r["sendp"]), "投机溢价(元/MWh)": _nd(r["premium"]),
        "信号": r["signal"],
        "当月可再生估计·历史同期(GWh)": _nd(r["ya_est"])} for r in a2["rows"]]),
        use_container_width=True, hide_index=True)
    if trades:
        import plotly.express as px
        mx = ic_data.monthly_exported_by_sender(trades).reset_index().melt(
            id_vars="m", var_name="send", value_name="gwh")
        st.plotly_chart(px.line(mx, x="m", y="gwh", color="send",
                                labels={"m": "", "gwh": "外送电量 GWh", "send": ""}),
                        use_container_width=True)


def _sec_backtest(conn, trades) -> None:
    st.caption("月前价代理 = 交易月前一月披露月报中的合约均价 (contract_avg_price，"
               "报告月 M−1 对应交割月 M)；交割月现货 = LingFeng 日前月度均价；"
               "落地价 = 该省对当月覆盖交易加权 (VWAP)。缺口月份显示 无数据，不插值。"
               "净价差 = 受端现货 − 送端现货 − 通道费；净价差仅在存在该省对交易时扣减通道费，"
               "无交易月份按零费显示。")
    if not trades:
        st.info("尚未导入华东跨省数据汇总。")
        return
    pairs = sorted({(t["send_anchor"], t["recv_province"]) for t in trades})
    pair = st.selectbox("省对", pairs, format_func=lambda p: f"{p[0]} → {p[1]}",
                        key="ic_a3_pair")
    months = sorted({t["month_start"] for t in trades})
    msel = st.multiselect("交割月", months, default=months[-3:], key="ic_a3_months")
    # month-ahead proxy: contract_avg_price at report month M-1 → keyed to delivery month M
    emm2 = _contract_prices(conn)
    month_ahead = {}
    for _, r in emm2.iterrows():
        if pd.notna(r["contract_avg_price_yuan_mwh"]):
            dm = (r["report_month"] + pd.offsets.MonthBegin(1)).date()
            month_ahead[(r["province"], dm)] = float(r["contract_avg_price_yuan_mwh"])
    # spot_prices_hourly columns are province/datetime/da_price (app.py:866-903)
    spot = _spot_monthly_avg(conn)
    spot_monthly = {(r["province"], r["m"]): float(r["p"]) for _, r in spot.iterrows()
                    if pd.notna(r["p"])}
    bt = ic_data.backtest_rows([pair], msel, month_ahead, spot_monthly, trades)
    st.dataframe(pd.DataFrame([{
        "送出": r["send"], "受入": r["recv"], "交割月": r["month"],
        "送出月前价(元/MWh)": _nd(r["send_ahead"]), "送出现货均价(元/MWh)": _nd(r["send_spot"]),
        "受入月前价(元/MWh)": _nd(r["recv_ahead"]), "受入现货均价(元/MWh)": _nd(r["recv_spot"]),
        "落地价VWAP(元/MWh)": _nd(r["landing"]),
        "落地-受端现货(元/MWh)": _nd(r["premium_over_recv_spot"]),
        "净价差(元/MWh)": _nd(r["realized_spread"])} for r in bt]),
        use_container_width=True, hide_index=True)
    hits = [r for r in bt if r["premium_over_recv_spot"] is not None]
    if hits:
        beat = sum(1 for r in hits if r["premium_over_recv_spot"] < 0)
        st.metric("落地价低于受端现货的月份占比", f"{100*beat/len(hits):.0f}% ({beat}/{len(hits)})")


def _sec_stack(conn, trades, a2) -> None:
    st.caption("确定性 merit-order 堆栈 + 价差回归参照。受入侧需求从落地成本最低的来源向上填充；"
               "送出侧可送电量 = 协议基线 + 义务缺口 ÷ 年内剩余月数 + 价差机会量"
               "（受通道剩余能力与历史月度峰值 ×1.2 约束）。下月月度口径；"
               "回归参照需 ≥4 个月历史点（月度省对成交量 ~ 当月价差）。")
    if not trades:
        st.info("尚未导入华东跨省数据汇总 — 无法建模。")
        return
    import plotly.graph_objects as go

    rules, overrides, mech_shares = a2["rules"], a2["overrides"], a2["mech_shares"]
    flows_all = ic_data.aggregate_flows(trades)
    agr = _agreements(conn)
    spot = _spot_monthly_avg(conn)
    spot_monthly = {(r["province"], r["m"]): float(r["p"]) for _, r in spot.iterrows()
                    if pd.notna(r["p"])}
    latest_m = max((m for (_, m) in spot_monthly), default=None)

    receivers = sorted({t["recv_province"] for t in trades})
    c1, c2, c3 = st.columns(3)
    recv = c1.selectbox("受入省", receivers,
                        index=receivers.index("上海") if "上海" in receivers else 0,
                        key="ic_s5_recv")
    recv_flows = [f for f in flows_all if f["recv"] == recv]
    months_n = max((f["months"] for f in recv_flows), default=1) or 1
    demand0 = round(sum(f["vol_gwh"] for f in recv_flows) / months_n, 0)
    demand = c2.number_input("下月需求 GWh（默认可编辑）", 0.0, 50000.0,
                             float(demand0), 50.0, key="ic_s5_demand")
    sens = c3.slider("价差敏感度（机会量弹性）", 0.0, 2.0, 1.0, 0.1, key="ic_s5_sens")

    # pair-level monthly volumes (regression points + historical max)
    pair_vol: dict[tuple, dict] = {}
    for t in trades:
        if t["recv_province"] != recv or not t["vol_post_mwh"]:
            continue
        k = (t["send_anchor"], t["month_start"])
        pair_vol[k] = pair_vol.get(k, 0.0) + t["vol_post_mwh"] / 1000

    # A2 gap per sender (same inputs as S3: renewable T12M, within, exported, pct)
    emm5 = _exchange_monthly(conn)
    emm5["report_month"] = pd.to_datetime(emm5["report_month"]).dt.date
    remaining_months = max(1, 12 - date.today().month + 1)

    def _gap_monthly(prov: str) -> float:
        pe = emm5[emm5["province"] == prov].sort_values("report_month")
        if pe.empty:
            return 0.0
        pct, _ = ic_data.resolve_mlt_pct(prov, rules, overrides)
        renewable = float((pe["wind_volume_gwh"].fillna(0) + pe["solar_volume_gwh"].fillna(0)).tail(12).sum())
        market_gwh = ic_model.market_renewable(renewable, mech_shares.get(prov))
        within = float(pe["medium_longterm_volume_gwh"].fillna(0).tail(12).sum())
        exported = sum((t["vol_post_mwh"] or 0) for t in trades if t["send_anchor"] == prov) / 1000
        gap = max(0.0, market_gwh * pct / 100 - within - exported)
        return gap / remaining_months

    sends = sorted({t["send_anchor"] for t in trades if t["recv_province"] == recv}
                   | {a["send_prov"] for a in agr if a["recv_prov"] == recv})
    candidates, overlay = [], []
    for s in sends:
        f = next((x for x in flows_all if x["send"] == s and x["recv"] == recv), None)
        sendp = f["sendp"] if f else None
        fee = f["fee"] if f else None
        agr_m = ic_model.monthly_agreement_volume(agr, s, recv)
        gap_m = _gap_monthly(s)
        local = spot_monthly.get((s, latest_m))
        spread = round(sendp - local, 1) if (sendp is not None and local is not None) else None
        monthly_vols = sorted(((m, v) for (sd, m), v in pair_vol.items() if sd == s))
        hist_max = max((v for _, v in monthly_vols), default=0.0)
        hist_avg = (sum(v for _, v in monthly_vols[-3:]) / len(monthly_vols[-3:])
                    if monthly_vols else 0.0)
        opp = ic_model.opportunistic_volume(spread, hist_max, sens)
        fc = ic_model.exporter_forecast(agr_m, hist_avg, gap_m, opp, None, hist_max or None)
        cost = ic_model.landed_cost(sendp, fee)
        candidates.append(dict(send=s, cost=cost, volume=fc["total"],
                               drivers=fc, sendp=sendp, fee=fee, spread=spread))
        pts = [(spot_monthly[(recv, m)] - spot_monthly[(s, m)] - (fee or 0), v)
               for (sd, m), v in pair_vol.items()
               if sd == s and (recv, m) in spot_monthly and (s, m) in spot_monthly]
        cur_spread = (spot_monthly.get((recv, latest_m), 0) - (local or 0) - (fee or 0))
        reg = ic_model.spread_regression(pts)
        overlay.append(dict(send=s, n=reg.get("n", 0), r2=reg.get("r2"),
                            reg_fc=round(reg["forecast"](cur_spread), 1) if reg.get("ok") else None))

    result = ic_model.importer_stack(candidates, demand)
    recv_spot = spot_monthly.get((recv, latest_m))

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("预计流入", f"{result['inflow']:,.0f} GWh")
    m2.metric("边际落地成本", _nd(result["marginal_price"]) + (" 元/MWh" if result["marginal_price"] else ""))
    m3.metric("需求缺口", f"{result['unfilled']:,.0f} GWh")
    m4.metric(f"{recv}现货均价({latest_m}月)" if latest_m else f"{recv}现货",
              _nd(recv_spot) + (" 元/MWh" if recv_spot else ""))

    # stack chart: allocated (solid) + unallocated (faded), cost-ordered, demand line
    fig = go.Figure()
    fig.add_bar(y=[a["send"] for a in result["stack"]],
                x=[a["allocated"] for a in result["stack"]],
                orientation="h", name="分配量", marker_color="#2563eb")
    fig.add_bar(y=[a["send"] for a in result["stack"]],
                x=[a["available"] - a["allocated"] for a in result["stack"]],
                orientation="h", name="未分配余量", marker_color="rgba(37,99,235,0.25)")
    fig.add_vline(x=demand, line_dash="dash", line_color="#e11d48",
                  annotation_text=f"需求 {demand:,.0f}")
    fig.update_layout(barmode="stack", height=60 + 44 * len(result["stack"]),
                      margin=dict(l=40, r=20, t=10, b=40),
                      xaxis_title="GWh/月", yaxis=dict(autorange="reversed"),
                      legend=dict(orientation="h", y=1.12))
    st.plotly_chart(fig, use_container_width=True)

    st.markdown("**送出侧分解与回归参照**")
    ov_by_send = {o["send"]: o for o in overlay}
    st.dataframe(pd.DataFrame([{
        "送出": c["send"],
        "落地成本(元/MWh)": _nd(c["cost"]),
        "上网VWAP": _nd(c["sendp"]), "通道费": _nd(c["fee"]),
        "与省内价差": _nd(c["spread"]),
        "协议GWh": f"{c['drivers']['agreement']:,.1f}",
        "历史基线GWh": f"{c['drivers']['hist_baseline']:,.1f}",
        "基线GWh": f"{c['drivers']['baseline']:,.1f}",
        "义务缺口GWh": f"{c['drivers']['obligation']:,.1f}",
        "机会量GWh": f"{c['drivers']['opportunistic']:,.1f}",
        "可送合计GWh": f"{c['drivers']['total']:,.1f}",
        "分配GWh": f"{next(a['allocated'] for a in result['stack'] if a['send']==c['send']):,.1f}",
        "回归预测GWh": _nd(ov_by_send[c["send"]]["reg_fc"]),
        "回归(n,r²)": f"({ov_by_send[c['send']]['n']}, {ov_by_send[c['send']]['r2'] if ov_by_send[c['send']]['r2'] is not None else '—'})"}
        for c in sorted(candidates, key=lambda x: (x["cost"] is None, x["cost"] or 0))]),
        use_container_width=True, hide_index=True)
    if result["marginal_price"] and recv_spot:
        diff = result["marginal_price"] - recv_spot
        st.caption(f"边际落地成本 vs {recv}现货: {diff:+.1f} 元/MWh — "
                   + ("受入仍优于本地现货。" if diff < 0 else "本地现货更优，堆栈上段缺乏经济性。"))


# ── 数据与假设 ────────────────────────────────────────────────────────────────

def _sec_agreements(conn, trades) -> None:
    st.subheader("政府间协议电量 (Gov Agreements)")
    st.caption("政府间框架/优先计划年送电量（GWh/年），行可直接编辑/增删，保存后入库并持久化。"
               "「2026华东成交」列为该省对在本 tab 华东交易中的实际成交（仅覆盖江苏/上海/浙江/福建受端）。"
               "种子数据来自公开报道，备注「待核实」— 请以官方文件为准修正。")
    _agr = _agreements(conn)
    _agr_rows = [dict(r, **{"2026华东成交": round(sum(
        (t["vol_post_mwh"] or 0) for t in trades
        if t["send_anchor"] == r["send_prov"] and t["recv_province"] == r["recv_prov"]) / 1000, 1)})
        for r in _agr]
    edited = st.data_editor(
        pd.DataFrame(_agr_rows).rename(columns={
            "send_prov": "送出省", "recv_prov": "受入省", "annual_gwh": "协议年电量GWh",
            "period": "协议期", "channel_hint": "通道", "source": "来源",
            "note": "备注", "2026华东成交": "2026华东成交GWh"}),
        num_rows="dynamic", use_container_width=True, hide_index=True,
        key="ic_agr_editor")
    if st.button("保存协议电量", key="ic_agr_save"):
        renamed = edited.rename(columns={
            "送出省": "send_prov", "受入省": "recv_prov", "协议年电量GWh": "annual_gwh",
            "协议期": "period", "通道": "channel_hint", "来源": "source", "备注": "note"})
        keep = renamed[renamed["send_prov"].notna() & renamed["recv_prov"].notna()]
        n = ic_ingest.save_agreements(conn, keep[
            ["send_prov", "recv_prov", "annual_gwh", "period",
             "channel_hint", "source", "note"]].to_dict("records"))
        _clear_ic_caches()
        st.success(f"已保存 {n} 条协议。")
        st.rerun()


def _sec_pct_mech(conn, a2) -> None:
    st.subheader("新能源中长期 MLT% 与机制占比")
    st.caption("MLT% 来源: 默认80% / 规则库 / 已覆盖；机制占比 (136号文) 空 = 未知/待填。保存后写入覆盖表。")
    rows = a2["rows"]
    if not rows:
        st.info("无送出省 — 需先导入交易或跨区组织快照。")
        return
    src_label = {"default": "默认80%", "rule": "规则库"}
    base = pd.DataFrame([{"省份": r["prov"], "MLT%": float(r["pct"]),
                          "机制占比%": float(r["mech"]) if r["mech"] is not None else None,
                          "MLT%来源": src_label.get(r["src"], "已覆盖")} for r in rows])
    edited = st.data_editor(
        base, hide_index=True, use_container_width=True, key="ic_pct_mech_editor",
        disabled=["省份", "MLT%来源"],
        column_config={"MLT%": st.column_config.NumberColumn(min_value=0.0, max_value=100.0, step=0.5),
                       "机制占比%": st.column_config.NumberColumn(min_value=0.0, max_value=100.0, step=1.0)})
    if st.button("保存 MLT% / 机制占比", key="ic_pct_mech_save"):
        n = 0
        for r, (_, e) in zip(rows, edited.iterrows()):
            if pd.notna(e["MLT%"]) and float(e["MLT%"]) != float(r["pct"]):
                ic_ingest.set_pct_override(conn, r["prov"], float(e["MLT%"]))
                n += 1
            if pd.notna(e["机制占比%"]) and (r["mech"] is None or float(e["机制占比%"]) != float(r["mech"])):
                ic_ingest.set_mech_share(conn, r["prov"], float(e["机制占比%"]))
                n += 1
        _clear_ic_caches()
        st.success(f"已保存 {n} 项修改。")
        st.rerun()


def _sec_grid(engine, channels) -> None:
    st.subheader("网架/装机参考快照 (第三方)")
    st.caption(f"来源: {ic_grid.SOURCE_URL} — 第三方快照，来源未经核实，仅作参考；"
               "不写入通道注册表（差异见下方交叉核对）。电厂点位与 SVG 坐标不入库。")
    c1, c2 = st.columns([1, 2])
    label = c1.text_input("快照标签", value="china-grid-map", key="ic_grid_label")
    up = c2.file_uploader("grid_data.json（留空则读取仓库 data/nodal/网架图/…/grid_data.json）",
                          type=["json"], key="ic_grid_up")
    if st.button("加载网架快照", key="ic_grid_load"):
        doc = None
        if up is not None:
            doc = json.load(up)
        elif _GRID_JSON.exists():
            doc = json.loads(_GRID_JSON.read_text())
        else:
            st.error(f"未找到 {_GRID_JSON} — 请上传 grid_data.json。")
        if doc is not None:
            projects, capacity = ic_grid.parse_snapshot(doc)
            vint = ic_grid.vintage(doc)
            with engine.begin() as c:
                n_p, n_c = ic_grid.replace_snapshot(c, projects, capacity, vint, label)
            _clear_ic_caches()
            st.success(f"已加载 {n_p} 项工程、{len({r['province'] for r in capacity})} 省装机（{n_c} 行）。")
    projects = _grid_projects(engine)
    cap_rows, vint = _grid_capacity(engine)
    if not projects and not cap_rows:
        st.info("网架快照尚未加载。")
        return
    lbl = (projects or cap_rows)[0].get("snapshot_label")
    st.caption(f"当前快照: {lbl} · 装机口径时点: "
               + (" · ".join(f"{k} {v}" for k, v in sorted(vint.items())) or "未知"))
    if projects:
        st.markdown(f"**输电工程 ({len(projects)})**")
        st.dataframe(pd.DataFrame([{
            "工程": p["name"], "简称": p["alias"], "类别": p["category"], "电压": p["voltage"],
            "容量MW": _nd(p["capacity_mw"]), "长度km": _nd(p["length_km"]),
            "起点": f"{p['start_station'] or ''} ({p['start_prov'] or '—'})",
            "终点": f"{p['end_station'] or ''} ({p['end_prov'] or '—'})",
            "状态": p["status"]} for p in projects]), use_container_width=True, hide_index=True)
    if cap_rows:
        cap = pd.DataFrame(cap_rows)
        pv = cap.pivot_table(index="province", columns="gen_type", values="capacity_mw",
                             aggfunc="sum").round(0)
        st.markdown(f"**各省装机 MW ({len(pv)} 省)**")
        st.dataframe(pv, use_container_width=True)
    if projects:
        xc = ic_grid.registry_crosscheck(projects, channels)
        st.markdown(f"**注册表交叉核对 ({len(xc)} 项差异，只读)**")
        if xc:
            st.dataframe(pd.DataFrame(xc).rename(columns={"project": "工程", "issue": "差异"}),
                         use_container_width=True, hide_index=True)
        else:
            st.caption("快照工程均已在注册表中且容量一致。")


# ── entry point ──────────────────────────────────────────────────────────────

def render(conn) -> None:
    st.title("跨区通道 Interconnector Trading")
    ic_ingest.ensure_tables(conn)
    tab_ov, tab_data = st.tabs(["总览", "数据与假设"])
    with tab_data:  # uploads first so a fresh import is visible on this run
        _upload_section(conn)

    channels = _channels(conn)
    if not channels:                      # first run: seed from registry
        ic_ingest.upsert_channels(conn, get_channels())
        _clear_ic_caches()
        channels = _channels(conn)
    if ic_ingest.seed_agreements_if_empty(conn):   # one-time gov-agreement seed
        _clear_ic_caches()
    if ic_ingest.seed_mech_share_if_empty(conn):   # one-time mechanism-share seed
        _clear_ic_caches()
    trades = _trades(conn)
    agg = ic_data.per_channel_agg(trades) if trades else {}
    engine = _engine()
    as_of = date.today()
    snap = _read_snapshot(conn, st.session_state.get("ic_snap_read", "2025-full"))
    a2 = _a2_compute(conn, trades, snap)
    mw = _maintenance(conn)

    with tab_data:
        _sec_agreements(conn, trades)
        _sec_pct_mech(conn, a2)
        _sec_grid(engine, channels)

    with tab_ov:
        focus = None
        if not trades:
            st.subheader("全国矩阵 送端 × 受端")
            st.info(_NO_TRADES)
            st.subheader("省份驾驶舱")
            st.info(_NO_TRADES)
        else:
            cells = ic_monthly.matrix_cells(trades)
            corr = ic_monthly.corridor_monthly(trades)
            pairs = tuple(sorted((c["send"], c["recv"]) for c in cells))
            try:   # price block: a DB failure degrades to a warning, the tab still renders
                outlooks = _outlooks(pairs, as_of, _price_history(engine), _mtm(engine), corr)
            except Exception as e:
                st.warning(f"价格数据暂不可用：{e}")
                outlooks = None
            connected = ic_conn.connected_pairs(channels, _grid_projects(engine), cells)
            _matrix(cells, connected, outlooks)
            tw = ic_monthly.trade_window(trades, as_of)
            derate = _derate_hours(mw, channels, tw["as_of"]) if mw else {}
            _cockpit(engine, channels, connected, cells, corr, trades, snap, outlooks, derate, as_of, tw)
            focus = st.session_state.get("ic_prov")
        st.subheader("通道拓扑")
        _topology(channels, agg, trades, focus)

        for title, fn in (
            ("通道明细 (by capacity)", lambda: _sec_channel_detail(channels, agg)),
            ("交易浏览器 (2026明细)", lambda: _sec_trade_browser(trades)),
            ("年度裕度 (旧口径: 全年容量 vs 成交)", lambda: _sec_boy(channels, agg)),
            ("通道基准交易量 2025/2026", lambda: _sec_benchmark(conn, trades)),
            ("检修窗口与通道降额", lambda: _sec_maintenance(mw, channels)),
            ("省间现货日报趋势 (A5)", lambda: _sec_a5(conn)),
            ("中长期交易结构 / YoY / 绿电溢价 (A4)", lambda: _sec_a4(trades, snap)),
            ("新能源中长期义务与出口信号 (A2)", lambda: _sec_a2(a2, trades)),
            ("价差回测 Month-Ahead Spread Backtest (S4)", lambda: _sec_backtest(conn, trades)),
            ("下月电量堆栈 Forecast Model (S5)", lambda: _sec_stack(conn, trades, a2)),
        ):
            with st.expander(title, expanded=False):
                fn()
