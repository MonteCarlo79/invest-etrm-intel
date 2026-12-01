"""Chart option builders for the 跨区通道 tab. Pure: no Streamlit calls.

ECharts option dicts are JSON-serialisable (None, never NaN / numpy types).
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import date

import pandas as pd

GREY = "#d1d5db"
_IM = {"蒙西", "蒙东", "锡盟"}


def _num(v):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else round(f, 4)


def matrix_options(cells, connected, mode):
    key = {"volume": "vol_gwh", "landed": "land", "spread": "spread"}[mode]
    by = {(c["send"], c["recv"]): c for c in cells}
    pairs = set(by) | set(connected)
    senders = sorted({p[0] for p in pairs})
    recvs = sorted({p[1] for p in pairs})
    data = []
    for s, r in sorted(pairs):
        x, y = recvs.index(r), senders.index(s)
        if (s, r) in by:
            data.append([x, y, _num(by[(s, r)].get(key))])
        else:
            data.append({"value": [x, y, None], "itemStyle": {"color": GREY}})
    vals = [d[2] for d in data if isinstance(d, list) and d[2] is not None]
    return {
        "tooltip": {"position": "top"},
        "grid": {"left": 90, "right": 40, "top": 40, "bottom": 70},
        "xAxis": {"type": "category", "data": recvs, "name": "受端"},
        "yAxis": {"type": "category", "data": senders, "name": "送端"},
        "visualMap": {"min": min(vals) if vals else 0, "max": max(vals) if vals else 1,
                      "calculable": True, "orient": "horizontal", "left": "center", "bottom": 0},
        "series": [{"type": "heatmap", "data": data, "label": {"show": True}}],
    }


def sankey_options(cells, province, direction, top_n=8):
    send = direction == "send"
    rel = [c for c in cells if c["send" if send else "recv"] == province]
    other_key = "recv" if send else "send"
    totals = defaultdict(float)
    for c in rel:
        totals[c[other_key]] += c["vol_gwh"] or 0
    keep = set(sorted(totals, key=totals.get, reverse=True)[:top_n])
    links = defaultdict(float)

    def add(a, b, v):
        if a != b and v:
            links[(a, b)] += v

    for c in rel:
        v = c["vol_gwh"] or 0
        other = c[other_key] if c[other_key] in keep else "其他"
        raws = [r for r in (c.get("send_raws") or []) if r != province]
        chans = c.get("channels") or []
        if send:
            for r in raws:
                add(r, province, v / len(raws))
        if other == "其他" or not chans:
            add(province, other, v) if send else add(other, province, v)
            continue
        for ch in chans:
            if send:
                add(province, ch, v / len(chans))
                add(ch, other, v / len(chans))
            else:
                add(other, ch, v / len(chans))
                add(ch, province, v / len(chans))
    names = []
    for a, b in links:
        for n in (a, b):
            if n not in names:
                names.append(n)
    return {
        "tooltip": {"trigger": "item"},
        "series": [{
            "type": "sankey", "emphasis": {"focus": "adjacency"},
            "data": [{"name": n} for n in names],
            "links": [{"source": a, "target": b, "value": round(v, 3)} for (a, b), v in links.items()],
        }],
    }


def headroom_options(rows):
    names, delivered, remaining, derate = [], [], [], []
    for r in rows:
        u = r.get("best_util")
        if r.get("remaining_gwh") is None:
            names.append(f"{r['name']} (无历史)")
        elif u is not None:
            names.append(f"{r['name']} ({u * 100:.0f}%)")
        else:
            names.append(r["name"])
        delivered.append(_num(r.get("delivered_gwh")) or 0)
        remaining.append(_num(r.get("remaining_gwh")) or 0)
        derate.append(_num(r.get("derate_gwh")) or 0)
    def s(name, data):
        return {"name": name, "type": "bar", "stack": "t", "data": data}
    return {
        "tooltip": {"trigger": "axis", "axisPointer": {"type": "shadow"}},
        "legend": {"data": ["已送", "剩余空间", "降容"]},
        "grid": {"left": 160, "right": 30, "top": 40, "bottom": 30},
        "xAxis": {"type": "value", "name": "GWh"},
        "yAxis": {"type": "category", "data": names, "inverse": True},
        "series": [s("已送", delivered), s("剩余空间", remaining), s("降容", derate)],
    }


def capacity_mix_options(cap_rows, vintages, province):
    if province in _IM:
        use, title = "内蒙古", "内蒙古全区装机 (未分区)"
    else:
        use, title = province, f"{province} 装机结构 (非交易电量结构)"
    rows = [r for r in cap_rows if r.get("province") == use]
    agg = defaultdict(float)
    for r in rows:
        agg[r["gen_type"]] += _num(r.get("capacity_mw")) or 0
    types = list(agg)
    labels = [f"{t}\n({vintages[t]})" if vintages.get(t) else t for t in types]
    return {
        "title": {"text": title},
        "tooltip": {"trigger": "axis"},
        "xAxis": {"type": "category", "data": labels},
        "yAxis": {"type": "value", "name": "MW"},
        "series": [{"type": "bar", "data": [round(agg[t], 1) for t in types]}],
    }


def _next_month(d):
    return pd.Timestamp(d.year + (d.month == 12), d.month % 12 + 1, 1)


def _horizon_months(h, as_of):
    nm = _next_month(as_of)
    if h == "next_month":
        return [nm]
    if h == "boy":
        return list(pd.date_range(nm, pd.Timestamp(as_of.year, 12, 1), freq="MS"))
    return list(pd.date_range(pd.Timestamp(as_of.year + 1, 1, 1), periods=12, freq="MS"))


def price_figure(history, outlook, as_of):
    import plotly.graph_objects as go
    fig = go.Figure()
    color = {"receiving": "#d62728", "sending": "#1f77b4", "landed": "#2ca02c"}
    names = {"receiving": "受端", "sending": "送端", "landed": "落地"}
    for k in ("receiving", "sending", "landed"):
        df = history.get(k)
        if df is not None and len(df):
            fig.add_scatter(x=df["month"], y=df["price"], mode="lines", name=names[k], line=dict(color=color[k]))
    for k, c in (("contract_recv", "receiving"), ("contract_send", "sending")):
        df = history.get(k)
        if df is not None and len(df):
            fig.add_scatter(x=df["month"], y=df["price"], mode="lines", name=f"{names[c]}合约",
                            line=dict(color=color[c], dash="dot"))
    mtm = history.get("mtm")
    if mtm is not None and len(mtm):
        cd = mtm["curve_date"].iloc[0]
        fig.add_scatter(x=mtm["month"], y=mtm["base"], mode="lines+markers", name=f"景融MtM ({cd})",
                        line=dict(color="#9467bd"))
    hz = {"next_month": "下月", "boy": "年内", "next_year": "次年"}
    for h, hn in hz.items():
        o = outlook.get(h)
        if not o:
            continue
        months = _horizon_months(h, as_of)
        for k, c in (("recv", "receiving"), ("send", "sending"), ("landed", "landed")):
            b = o.get(k)
            if not b or b.get("p50") is None:
                continue
            xs = [months[0], months[-1]] if len(months) > 1 else [months[0]]
            hover = f"{hn}{names[c]} P50 {b['p50']:.0f}" + (f" ({b['label']})" if b.get("label") else "")
            if b.get("p10") is not None and b.get("p90") is not None:
                fig.add_scatter(x=xs, y=[b["p90"]] * len(xs), mode="lines", line=dict(width=0),
                                showlegend=False, hoverinfo="skip")
                fig.add_scatter(x=xs, y=[b["p10"]] * len(xs), mode="lines", line=dict(width=0), fill="tonexty",
                                fillcolor="rgba(150,150,150,0.2)", showlegend=False, hoverinfo="skip")
            fig.add_scatter(x=xs, y=[b["p50"]] * len(xs), mode="lines+markers", name=f"{hn}{names[c]} P50",
                            line=dict(color=color[c], dash="dash"), hovertext=hover, hoverinfo="text")
    if outlook.get("boy") or outlook.get("next_year"):
        fig.add_annotation(text="区间为月度经验残差，年度均值的不确定性被高估", xref="paper", yref="paper",
                           x=0, y=-0.2, showarrow=False, font=dict(size=10, color="#6b7280"))
    x = pd.Timestamp(as_of).isoformat()
    fig.add_shape(type="line", x0=x, x1=x, xref="x", y0=0, y1=1, yref="paper",
                  line=dict(color="#6b7280", dash="dot"))
    fig.add_annotation(x=x, y=1, yref="paper", text="as-of", showarrow=False)
    fig.update_layout(yaxis_title="元/MWh", hovermode="x unified", margin=dict(b=80))
    return fig
