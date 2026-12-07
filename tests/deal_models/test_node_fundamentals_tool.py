import json
from libs.deal_models.adapters import agent_tools


def _p(name, rank, zt="负荷中心", grade="A"):
    return {"province": "宁夏", "node_name": name, "asof_date": "2026-12-06",
            "zone_type": zt, "play": "现货套利", "grade": grade,
            "signals": {"price_gap": 8.0, "value_rank_pct": rank, "midday_gap": 1.0},
            "basis": {"price_gap": "measured", "zone_type": "inferred",
                      "play": "owner_note", "unknowns": ["接入容量", "备案排队"]},
            "override": None, "flags": []}


ROWS = [_p("宁夏.银川变/110kV.1", 90), _p("宁夏.吴忠变/220kV.1", 80),
        _p("宁夏.中卫变/35kV.1", 70), _p("宁夏.石嘴山变.1", 60),
        _p("宁夏.固原变/10kV", 50), _p("宁夏.灵武变/10kV", 40, "送出受限", "C")]


def _patch(monkeypatch, rows=ROWS, note="N" * 2000):
    monkeypatch.setattr(agent_tools, "_lazy_engine", lambda: object())
    monkeypatch.setattr(agent_tools._zone_store, "latest", lambda eng, prov=None: list(rows))
    monkeypatch.setattr(agent_tools._zone_rules, "load_zone_note", lambda eng, prov: note)


def test_tool_registered():
    t = next(t for t in agent_tools.AGENT_TOOLS if t["name"] == "get_node_fundamentals")
    assert t["description"].startswith("查询某省节点（或变电站）的分区类型")
    assert t["input_schema"]["required"] == ["province", "query"]


def test_tool_substring_match_and_peers(monkeypatch):
    _patch(monkeypatch)
    out = json.loads(agent_tools.dispatch_tool(
        "get_node_fundamentals", {"province": "宁夏", "query": "银川"}))
    m = out["matches"][0]
    assert m["node_name"] == "宁夏.银川变/110kV.1" and len(out["matches"]) == 1
    assert [p["node_name"] for p in m["peers"]] == [
        "宁夏.吴忠变/220kV.1", "宁夏.中卫变/35kV.1", "宁夏.石嘴山变.1", "宁夏.固原变/10kV"]
    assert set(m["peers"][0]) == {"node_name", "zone_type", "grade", "value_rank_pct"}
    assert len(out["zone_note_excerpt"]) == 1500


def test_tool_no_match_hint(monkeypatch):
    _patch(monkeypatch, note=None)
    out = json.loads(agent_tools.dispatch_tool(
        "get_node_fundamentals", {"province": "宁夏", "query": "不存在"}))
    assert out["matches"] == []
    assert "银川变" in out["hint"] and "石嘴山变" in out["hint"]


def test_tool_labels_and_unknowns(monkeypatch):
    _patch(monkeypatch, note=None)
    out = json.loads(agent_tools.dispatch_tool(
        "get_node_fundamentals", {"province": "宁夏", "query": "银川"}))
    assert out["unknowns"] == ["接入容量", "备案排队"]
    assert "measured" in out["labels"]
    assert out["zone_note_excerpt"] is None
    bs = out["matches"][0]["basis_summary"]
    assert bs == {"measured": ["price_gap"], "inferred": ["zone_type"], "owner_note": ["play"]}
    assert "basis" not in out["matches"][0]


def test_tool_error(monkeypatch):
    monkeypatch.setattr(agent_tools, "_lazy_engine", lambda: object())
    def boom(*a, **k): raise RuntimeError("no table")
    monkeypatch.setattr(agent_tools._zone_store, "latest", boom)
    out = json.loads(agent_tools.dispatch_tool(
        "get_node_fundamentals", {"province": "宁夏", "query": "x"}))
    assert out == {"error": "节点分区数据暂不可用"}
