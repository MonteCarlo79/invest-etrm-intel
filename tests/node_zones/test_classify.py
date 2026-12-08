# tests/node_zones/test_classify.py
"""Rule-based node zone classifier — rows as dicts / small frames, no DB."""
import pandas as pd
import pytest

from services.node_zones import classify as cl
from shared.zone_rules import DEFAULTS

R = DEFAULTS


def _row(**kw):
    base = dict(node_name="n", price_gap=0.0, midday_gap=0.0, evening_gap=0.0, night_gap=0.0,
                separation_freq=0.0, two_sided_freq=0.0, solar_beta=0.0, node_spread=300.0,
                province_spread=300.0, spread_2h_yuan_mwh=200.0, value_rank_pct=50.0,
                pf_rev_per_mw=None, pf_rank_pct=None, congestion_mean=None,
                congestion_neg_share=None, days_covered=90)
    base.update(kw)
    return base


def test_load_centre():
    out = cl.classify(_row(evening_gap=20, price_gap=8, value_rank_pct=80), R, False)
    assert (out["zone_type"], out["play"], out["grade"]) == ("负荷中心", "现货套利 + 顶峰", "A")
    assert cl.classify(_row(evening_gap=20, price_gap=8, value_rank_pct=30), R, False)["grade"] == "B"
    # 蒙西 also needs a positive congestion component
    assert cl.classify(_row(evening_gap=20, price_gap=8, congestion_mean=-1), R, True)["zone_type"] != "负荷中心"
    assert cl.classify(_row(evening_gap=20, price_gap=8, congestion_mean=3), R, True)["zone_type"] == "负荷中心"


def test_solar_rich():
    out = cl.classify(_row(midday_gap=-30, solar_beta=-4, night_gap=-2, evening_gap=1,
                           value_rank_pct=80, node_spread=400), R, False)
    assert (out["zone_type"], out["play"], out["grade"]) == ("光伏富集", "午间低价充电、晚峰放电", "A")
    assert out["flags"] == []
    # spread not above province -> B
    assert cl.classify(_row(midday_gap=-30, solar_beta=-4, value_rank_pct=80, node_spread=200),
                       R, False)["grade"] == "B"
    # positive beta: midday discount is not solar-driven
    assert cl.classify(_row(midday_gap=-30, solar_beta=2), R, False)["zone_type"] != "光伏富集"


def test_export_beats_solar():
    out = cl.classify(_row(midday_gap=-40, night_gap=-15, evening_gap=-12, solar_beta=-6,
                           value_rank_pct=90), R, False)
    assert (out["zone_type"], out["play"], out["grade"]) == ("送出受限", "回避套利", "C")


def test_mengxi_congestion_required_for_export():
    deep = dict(midday_gap=-40, night_gap=-15, evening_gap=-12, solar_beta=None)
    assert cl.classify(_row(**deep), R, False)["zone_type"] == "送出受限"
    assert cl.classify(_row(**deep), R, True)["zone_type"] != "送出受限"          # no congestion data
    assert cl.classify(_row(**deep, congestion_neg_share=0.2), R, True)["zone_type"] != "送出受限"
    assert cl.classify(_row(**deep, congestion_neg_share=0.7), R, True)["zone_type"] == "送出受限"


def test_two_sided_is_partition():
    out = cl.classify(_row(two_sided_freq=0.12, value_rank_pct=80), R, False)
    assert (out["zone_type"], out["play"], out["grade"]) == ("分区受限", "套利，注意调度/限电风险", "B")
    assert cl.classify(_row(two_sided_freq=0.12, value_rank_pct=60), R, False)["grade"] == "C"
    assert cl.classify(_row(two_sided_freq=0.08), R, False)["zone_type"] == "平衡"


def test_solar_with_partition_flag_grade_c():
    out = cl.classify(_row(midday_gap=-30, solar_beta=-4, two_sided_freq=0.2,
                           value_rank_pct=95, node_spread=500), R, False)
    assert out["zone_type"] == "光伏富集"
    assert out["flags"] == ["分区受限"]
    assert out["grade"] == "C"


def test_no_solar_data():
    out = cl.classify(_row(midday_gap=-30, solar_beta=None), R, False)
    assert out["zone_type"] == "平衡"
    assert "solar_beta" in out["basis"]["missing"]
    assert "solar_beta" not in out["basis"] or out["basis"].get("solar_beta") != "measured"


def test_grade_thresholds():
    grades = [cl.classify(_row(value_rank_pct=r), R, False)["grade"] for r in (80, 50, 20)]
    assert grades == ["A", "B", "C"]
    out = cl.classify(_row(value_rank_pct=80), R, False)
    assert out["zone_type"] == "平衡" and out["play"] == "现货套利"
    assert out["basis"]["zone_type"] == "inferred" and out["basis"]["midday_gap"] == "measured"


def test_new_node_is_insufficient_not_ranked():
    sig = pd.DataFrame([_row(node_name=f"old{i}", spread_2h_yuan_mwh=100.0 + 50 * i) for i in range(3)]
                       + [_row(node_name="new", days_covered=30, spread_2h_yuan_mwh=999.0)])
    out = {p["node_name"]: p for p in cl.classify_province(sig, R, False, [])}
    assert out["new"]["zone_type"] == "数据不足"
    assert out["new"]["play"] == "数据不足，暂不评级"
    assert out["new"]["grade"] is None
    assert out["new"]["signals"]["value_rank_pct"] is None
    assert [out[f"old{i}"]["signals"]["value_rank_pct"] for i in range(3)] == \
        pytest.approx([100 / 3, 200 / 3, 100])
    assert out["old2"]["grade"] == "A" and out["old0"]["grade"] == "C"
    assert out["new"]["unknowns"] == ["接入容量", "备案排队"]


def test_override_applies_to_all_matches():
    sig = pd.DataFrame([_row(node_name="甘肃.庄华变/330kV.330kVⅠ母"),
                        _row(node_name="甘肃.庄华变/330kV.330kVⅡ母"),
                        _row(node_name="甘肃.河西变/750kV.750kVⅠ母")])
    ov = [{"match": "庄华变", "type": "负荷中心", "grade": "A", "crowding": "高", "note": "主人标注"}]
    out = {p["node_name"]: p for p in cl.classify_province(sig, R, False, ov)}
    for n in ("甘肃.庄华变/330kV.330kVⅠ母", "甘肃.庄华变/330kV.330kVⅡ母"):
        p = out[n]
        assert (p["zone_type"], p["grade"], p["play"]) == ("负荷中心", "A", "现货套利 + 顶峰")
        assert p["override"] == ov[0]
        assert p["basis"]["zone_type"] == "owner_note" and p["basis"]["grade"] == "owner_note"
        assert p["basis"]["play"] == "inferred"
    other = out["甘肃.河西变/750kV.750kVⅠ母"]
    assert other["override"] is None and other["zone_type"] == "平衡"
    assert other["basis"]["zone_type"] == "inferred"


def test_type_override_recomputes_grade():
    sig = pd.DataFrame([_row(node_name=f"x{i}", spread_2h_yuan_mwh=100.0 + 50 * i) for i in range(4)])
    # x3 is 平衡 A (rank 100); owner says 送出受限 without a grade → grade C, inferred
    out = {p["node_name"]: p for p in cl.classify_province(sig, R, False, [{"match": "x3", "type": "送出受限"}])}
    p = out["x3"]
    assert (p["zone_type"], p["play"], p["grade"]) == ("送出受限", "回避套利", "C")
    assert p["basis"]["zone_type"] == "owner_note" and p["basis"]["grade"] == "inferred"


def test_type_override_clears_solar_flag():
    sig = pd.DataFrame([_row(node_name=f"s{i}", midday_gap=-30, solar_beta=-4, two_sided_freq=0.2,
                             node_spread=500, spread_2h_yuan_mwh=100.0 + 50 * i) for i in range(4)])
    base = {p["node_name"]: p for p in cl.classify_province(sig, R, False, [])}
    assert base["s3"]["flags"] == ["分区受限"] and base["s3"]["grade"] == "C"
    out = {p["node_name"]: p for p in cl.classify_province(sig, R, False, [{"match": "s3", "type": "平衡"}])}
    p = out["s3"]
    assert p["zone_type"] == "平衡" and p["flags"] == [] and p["grade"] == "A"   # rank 100 → 平衡 A
    assert p["play"] == "现货套利"


def test_unknown_override_type_rejected_not_raised():
    sig = pd.DataFrame([_row(node_name="甘肃.庄华变/330kV")])
    out = cl.classify_province(sig, R, False, [{"match": "庄华变", "type": "火电区", "grade": "A"}])
    p = out[0]
    assert p["zone_type"] == "平衡" and p["basis"]["zone_type"] == "inferred"
    assert set(p["override"]) == {"rejected"} and "火电区" in p["override"]["rejected"]


def test_wind_rich_fires_without_midday_discount():
    row = dict(price_gap=-28, midday_gap=-8, evening_gap=-39, night_gap=-39,
               congestion_neg_share=0.38, solar_beta=None, value_rank_pct=95)
    out = cl.classify(_row(**row), R, True)
    assert (out["zone_type"], out["grade"], out["flags"]) == ("风电富集", "C", ["调频候选"])
    assert out["play"] == PLAYS_WIND
    assert cl.classify(_row(**{**row, "midday_gap": -25}), R, True)["zone_type"] == "送出受限"


def test_a_grade_premium_floor():
    base = dict(value_rank_pct=80, spread_2h_yuan_mwh=200.0)
    assert cl.classify(_row(**base, spread_2h_premium=5), R, False)["grade"] == "B"
    assert cl.classify(_row(**base, spread_2h_premium=12), R, False)["grade"] == "A"
    lc = dict(evening_gap=20, price_gap=8, **base)
    assert cl.classify(_row(**lc, spread_2h_premium=5), R, False)["grade"] == "B"


def test_premium_is_over_graded_nodes_only():
    sig = pd.DataFrame([_row(node_name=f"o{i}", spread_2h_yuan_mwh=v)
                        for i, v in enumerate((100.0, 200.0, 205.0, 300.0))]
                       + [_row(node_name="new", days_covered=30, spread_2h_yuan_mwh=9999.0)])
    out = {p["node_name"]: p for p in cl.classify_province(sig, R, False, [])}
    assert out["o3"]["grade"] == "A"        # median 202.5, premium 97.5, rank 100
    assert out["o2"]["grade"] == "B"        # rank 75 but premium 2.5 < 10
    assert out["new"]["grade"] is None


PLAYS_WIND = "风电富集：夜间低价可充，但大风时段放电易受调度限制 → 不宜纯套利；调频/容量补偿候选（压成本、提 K）"
