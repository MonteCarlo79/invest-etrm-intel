"""Streamlit pages for the lane data feeds: asset-risk 申报与出清 and the Trader app's 滨州储能 tab
(design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md). Data only, no ¥ attribution."""
from __future__ import annotations

from datetime import date, timedelta

import altair as alt
import streamlit as st

from libs.feed_views.queries import (bid_summary, binzhou_coverage, binzhou_day, latest_day, missing_days,
                                      weiqiao_coverage, weiqiao_day)


def _freshness(last: date, today: date) -> str:
    n = (today - last).days
    return f"最新数据 {last}" + (f"（{n} 天前）" if n > 0 else "")


def render_binzhou(engine) -> None:
    today = date.today()
    cov = binzhou_coverage(engine, today - timedelta(days=30), today + timedelta(days=1))
    last = latest_day(cov)
    if last is None:
        st.info("暂无数据")
        return
    st.caption(_freshness(last, today) + " · 来源：滨州储能对接群（Codex 采集）")
    recent = cov[(cov["trading_day"] >= today - timedelta(days=14)) & (cov["trading_day"] <= today)]
    gaps = missing_days(recent, ["bid", "da"])
    if gaps:
        st.warning("缺数日期：" + "、".join(d.strftime("%m-%d") for d in gaps))
    day = st.date_input("交易日", value=last, key="feed_binzhou_day")
    d = binzhou_day(engine, day)
    st.markdown(f"**申报**：{bid_summary(d['bid'])}")
    status = (d["bid"] or {}).get("status_24h")
    if status:
        st.caption(f"24 小时申报状态：{status}")
    da = d["da"]
    if da.empty:
        st.info("当日无日前出清")
    else:
        net = da[da["component"] == "net"]
        st.markdown("**日前出清（净出力 MW）**")
        st.line_chart(net.set_index("slot")["mw"])
        st.dataframe(net[["time_label", "mw", "mwh", "price"]], hide_index=True, use_container_width=True)
        other = da[da["component"] != "net"]
        if not other.empty:
            with st.expander("发电 / 用电分量"):
                st.dataframe(other, hide_index=True, use_container_width=True)
    if not d["id_plan"].empty:
        st.markdown("**日内计划（MW）**")
        st.line_chart(d["id_plan"].set_index("minute_of_day")["plan_mw"])
    if not d["fm"].empty:
        st.markdown("**调频出清（小时）**")
        st.dataframe(d["fm"], hide_index=True, use_container_width=True)


def bid_curve_chart(b) -> alt.Chart:
    """Piecewise linear between the 出力点 (山东电力市场规则 8.3.4–8.3.5: the incremental price between two points
    is set by the line joining them); spans only first to last point, no step, no smoothing. Numeric reads of
    the curve use services.thermal_agency.curve.bid_price_at."""
    return alt.Chart(b.sort_values("mw")).mark_line(interpolate="linear", point=True).encode(
        x=alt.X("mw:Q", title="出力 MW"), y=alt.Y("price:Q", title="报价 ¥/MWh"))


def _gap_text(recent, col: str) -> str:
    parts = []
    for unit, g in recent.groupby("unit", sort=False):
        days = missing_days(g, [col])
        if days:
            parts.append(f"{unit} " + "、".join(d.strftime("%m-%d") for d in days))
    return "；".join(parts)


def render_weiqiao(engine) -> None:
    today = date.today()
    cov = weiqiao_coverage(engine, today - timedelta(days=30), today + timedelta(days=1))
    last = latest_day(cov)
    if last is None:
        st.info("暂无数据")
        return
    st.caption(_freshness(last, today) + " · 来源：魏桥火电数据共享群（Codex 采集）")
    recent = cov[(cov["trading_day"] >= today - timedelta(days=14)) & (cov["trading_day"] <= today)]
    gaps = [f"{label}：{txt}" for label, col in (("出清缺数", "clear"), ("报价缺数", "bid"))
            if (txt := _gap_text(recent, col))]
    if gaps:
        st.warning("\n\n".join(gaps))
    day = st.date_input("交易日", value=last, key="feed_weiqiao_day")
    d = weiqiao_day(engine, day)
    if d["bids"].empty and d["clear"].empty:
        st.info("当日无数据")
        return
    st.caption("报价来自截图 OCR（两次识别一致才入库）；相邻报价点之间按直线插值（山东电力市场规则 8.3.4–8.3.5），启动费用不计入曲线")
    for unit in sorted(set(d["bids"]["unit"]) | set(d["clear"]["unit"])):
        st.markdown(f"**{unit} 机组**")
        b, c = d["bids"][d["bids"]["unit"] == unit], d["clear"][d["clear"]["unit"] == unit]
        left, right = st.columns(2)
        with left:
            if b.empty:
                st.caption("无报价")
            else:
                st.altair_chart(bid_curve_chart(b), use_container_width=True)
        with right:
            if c.empty:
                st.caption("无出清")
            else:
                st.line_chart(c.set_index("slot")["mw"])
                st.caption(f"Σ电量 {c['mwh'].sum():.1f} MWh · 出清价时段均值 {c['price'].mean():.1f} ¥/MWh")
