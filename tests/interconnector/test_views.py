import json
from datetime import date

import pandas as pd

from services.interconnector.views import (
    capacity_mix_options, headroom_options, matrix_options, price_figure, sankey_options)

CELLS = [dict(send="甘肃", recv="上海", vol_gwh=120.0, land=390.0, sendp=260.0, fee=60.0, send_raws=["甘肃风光"])]


def test_matrix_grey_for_connected_untraded():
    o = matrix_options(CELLS, {("甘肃", "上海"), ("宁夏", "上海")}, "volume")
    greys = [d for d in o["series"][0]["data"] if isinstance(d, dict) and d.get("itemStyle", {}).get("color") == "#d1d5db"]
    assert len(greys) == 1
    assert len(o["series"][0]["data"]) == 2
    json.dumps(o)


def test_matrix_modes_and_empty():
    assert matrix_options([], set(), "spread")["series"][0]["data"] == []
    o = matrix_options(CELLS, set(), "landed")
    assert o["series"][0]["data"][0][2] == 390.0
    o = matrix_options(CELLS, set(), "spread")
    assert o["series"][0]["data"][0][2] is None
    json.dumps(o)


def test_sankey_send_direction_nodes():
    o = sankey_options(CELLS, "甘肃", "send")
    names = {n["name"] for n in o["series"][0]["data"]}
    assert {"甘肃风光", "甘肃", "上海"} <= names
    json.dumps(o)


def test_sankey_channels_split_and_other():
    cells = [dict(send="甘肃", recv=f"R{i}", vol_gwh=10.0 + i, send_raws=[], channels=["A", "B"]) for i in range(10)]
    o = sankey_options(cells, "甘肃", "send", top_n=3)
    links = o["series"][0]["links"]
    assert any(l["target"] == "其他" or l["source"] == "其他" for l in links)
    assert any(l["source"] == "甘肃" and l["target"] == "A" for l in links)
    assert len([n for n in o["series"][0]["data"] if n["name"].startswith("R")]) == 3
    r = sankey_options(CELLS, "上海", "recv")
    assert {"甘肃", "上海"} <= {n["name"] for n in r["series"][0]["data"]}
    json.dumps(r)


def test_headroom():
    rows = [dict(name="A", gw=4, delivered_gwh=10.0, remaining_gwh=5.0, derate_gwh=1.0, best_util=0.8),
            dict(name="B", gw=4, delivered_gwh=0.0, remaining_gwh=None, derate_gwh=0.0, best_util=None)]
    o = headroom_options(rows)
    assert len(o["series"]) == 3
    assert any("无历史" in c for c in o["yAxis"]["data"])
    assert any("80%" in c for c in o["yAxis"]["data"])
    json.dumps(o)
    o = headroom_options([dict(rows[0], shared=True), rows[1]])
    assert o["yAxis"]["data"][0] == "A (80%) · 经由/共享" and "经由/共享" not in o["yAxis"]["data"][1]


def _h(v):
    return pd.DataFrame({"month": pd.to_datetime(["2026-09-01", "2026-10-01"]), "price": [v, v + 1.0]})


def test_price_figure():
    band = dict(p10=300.0, p50=350.0, p90=400.0, n=20, label="", months_covered=1, months_requested=1)
    nob = dict(p10=None, p50=None, p90=None, n=0, label="无预测", months_covered=0, months_requested=1)
    out = {"basis": 5.0, "basis_n": 9,
           "next_month": dict(recv=band, send=band, landed=band, spread=band, fee=60.0),
           "boy": dict(recv=nob, send=band, landed=band, spread=band, fee=None)}
    hist = {"receiving": _h(400.0), "sending": _h(250.0), "landed": _h(390.0), "contract_recv": _h(380.0),
            "mtm": pd.DataFrame({"month": pd.to_datetime(["2026-12-01"]), "base": [350.0], "low": [330.0],
                                 "high": [370.0], "curve_date": ["2026-11-20"]})}
    f = price_figure(hist, out, date(2026, 11, 30))
    assert any(t.name == "景融MtM (2026-11-20)" for t in f.data)
    json.dumps(f.to_plotly_json(), default=str)
    price_figure({}, {}, date(2026, 11, 30))


def test_capacity_mix_labels():
    o = capacity_mix_options([dict(province="内蒙古", gen_type="风电", capacity_mw=1.0)], {"风电": "2026-02"}, "锡盟")
    assert "内蒙古全区装机 (未分区)" in o["title"]["text"]
    assert "2026-02" in o["xAxis"]["data"][0]
    o = capacity_mix_options([dict(province="甘肃", gen_type="风电", capacity_mw=1.0)], {}, "甘肃")
    assert "甘肃 装机结构 (非交易电量结构)" in o["title"]["text"]
    json.dumps(o)


def _band_xs(as_of):
    band = dict(p10=300.0, p50=350.0, p90=400.0, n=20, label="", months_covered=1, months_requested=1)
    h = dict(recv=band, send=band, landed=band, spread=band, fee=None)
    f = price_figure({}, {"next_month": h, "boy": h, "next_year": h}, as_of)
    return {t.name: [pd.Timestamp(x) for x in t.x] for t in f.data if t.name and t.name.endswith("落地 P50")}


def test_price_figure_horizons_december():
    xs = _band_xs(date(2026, 12, 1))
    assert xs["下月落地 P50"] == [pd.Timestamp("2027-01-01")]
    assert xs["年内落地 P50"] == [pd.Timestamp("2026-12-01")]
    assert xs["次年落地 P50"] == [pd.Timestamp("2027-01-01"), pd.Timestamp("2027-12-01")]


def test_price_figure_horizons_midyear():
    xs = _band_xs(date(2026, 6, 15))
    assert xs["年内落地 P50"] == [pd.Timestamp("2026-06-01"), pd.Timestamp("2026-12-01")]
    assert xs["下月落地 P50"] == [pd.Timestamp("2026-07-01")]
