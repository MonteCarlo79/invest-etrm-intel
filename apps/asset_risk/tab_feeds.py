"""申报与出清: the lane data feeds' daily data for the books that have them (data only, no ¥ attribution;
design docs/superpowers/specs/2026-12-16-lane-data-feeds-design.md)."""
from __future__ import annotations

import streamlit as st

from libs.feed_views.pages import render_binzhou, render_weiqiao


def render_feeds(engine) -> None:
    st.subheader("滨州储能 · book 16")
    render_binzhou(engine)
    st.subheader("魏桥代理 · book 31")
    render_weiqiao(engine)
