"""Streamlit pages for the lane data feeds: asset-risk 申报与出清 and the Trader app's 滨州储能 tab
(design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md). Data only, no ¥ attribution."""
from __future__ import annotations

from datetime import date, timedelta

import streamlit as st

from libs.feed_views.queries import bid_summary, binzhou_coverage, binzhou_day, latest_day, missing_days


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
