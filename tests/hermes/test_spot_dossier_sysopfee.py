"""Headless Strategist: dossier + sysopfee tools and the empty-answer retry (no DB, no API)."""
import json
from unittest.mock import patch

import services.hermes.market_agent_bridge as bridge
from services.hermes import province_dossier as pd

DOC = "# 陕西 市场档案\n\n摘要\n\n## Q7 储能价差与调频收益\n\n- a\n\n## Q8 系统运行费\n\n- 0.1149\n\n## Q9 售电\n\n- c\n"


def test_select_sections_keeps_title_and_matches():
    out = pd.select_sections(DOC, ["Q8"])
    assert out.startswith("# 陕西 市场档案")
    assert "0.1149" in out and "## Q7" not in out and "## Q9" not in out
    assert "## Q7" in pd.select_sections(DOC, ["调频"])
    assert pd.select_sections(DOC, None) == DOC


def test_select_sections_always_keeps_field_intel():
    doc = pd.add_field_intel(DOC, "2025-04-08", "correction", "含 0.35 补贴，真实价差 0.18")
    out = pd.select_sections(doc, ["Q7"])
    assert "## Q7" in out and "真实价差 0.18" in out and "## Q8" not in out


def test_grounding_rules_reach_all_three_agents():
    import inspect
    from services.hermes import policy_tools
    import services.bess_map.headless_agent as bm
    import services.mengxi_trading.headless_agent as mx
    assert "数据中未能确定原因" in policy_tools.GROUNDING_RULES
    for mod in (bridge, bm, mx):
        assert "GROUNDING_RULES" in inspect.getsource(mod)


def test_dossier_for_tool_alias_and_unknown(monkeypatch):
    pd._CACHE.clear()
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": DOC if p == "河北南网" else "")
    hit = pd.dossier_for_tool("河北", ["Q8"])
    assert hit["province"] == "河北南网" and "0.1149" in hit["text"] and not hit["truncated"]
    assert "error" in pd.dossier_for_tool("火星")
    pd._CACHE.clear()


class _Block:
    def __init__(self, type_, **kw):
        self.type = type_
        for k, v in kw.items():
            setattr(self, k, v)


class _Resp:
    def __init__(self, stop_reason, content):
        self.stop_reason = stop_reason
        self.content = content


class _Scripted:
    """Turn 1: call get_sysopfee. Turn 2: empty end_turn. Turn 3 (no tools): the answer."""

    def __init__(self):
        self.calls = []

    @property
    def messages(self):
        return self

    def create(self, **kw):
        self.calls.append(kw)
        n = len(self.calls)
        if n == 1:
            return _Resp("tool_use", [_Block("tool_use", name="get_sysopfee", id="t1",
                                             input={"provinces": ["陕西"], "start_month": "2026-12"})])
        if n == 2:
            return _Resp("end_turn", [])
        return _Resp("end_turn", [_Block("text", text="陕西 2026-12 为 0.1149 元/kWh")])


def _run(client, sysop_rows):
    patches = [
        patch("services.knowledge_pool.expert_memory.get_relevant_insights", return_value=[]),
        patch("services.knowledge_pool.expert_memory.inject_expert_memory", return_value=""),
        patch("services.knowledge_pool.expert_memory.extract_spot_insights", return_value=None),
        patch("shared.anthropic_client.make_client", return_value=client),
        patch("services.hermes.sysopfee_etl.read_sysopfee", return_value=sysop_rows),
    ]
    for p in patches:
        p.start()
    try:
        return bridge._run_spot_query("陕西 2026 年 12 月系统运行费？", api_key="k")
    finally:
        for p in patches:
            p.stop()


def test_sysopfee_tool_and_empty_answer_retry():
    client = _Scripted()
    rows = [{"province": "陕西", "month": "2026-12", "fee_yuan_kwh": 0.1149, "source": "x", "ingested": "2026-12-08"}]
    out = _run(client, rows)
    assert out == "陕西 2026-12 为 0.1149 元/kWh"
    assert len(client.calls) == 3
    assert {t["name"] for t in client.calls[0]["tools"]} >= {"get_province_dossier", "get_sysopfee"}
    assert client.calls[2]["tools"] == []                       # retry is tool-free
    last_user = client.calls[2]["messages"][-1]
    assert last_user["role"] == "user"
    tool_result = next(b for b in last_user["content"] if b.get("type") == "tool_result")
    assert json.loads(tool_result["content"])["rows"][0]["fee_yuan_kwh"] == 0.1149
    assert any(b.get("type") == "text" for b in last_user["content"])  # nudge appended, no empty assistant turn


class _AlwaysEmpty(_Scripted):
    def create(self, **kw):
        self.calls.append(kw)
        return _Resp("end_turn", [])


def test_empty_twice_returns_message_not_blank():
    out = _run(_AlwaysEmpty(), [])
    assert out.startswith("（未能生成回答")


class _QuantScripted(_Scripted):
    """Quant agent: turn 1 reads the 河北南网 dossier, turn 2 answers."""

    def create(self, **kw):
        self.calls.append(kw)
        if len(self.calls) == 1:
            return _Resp("tool_use", [_Block("tool_use", name="get_province_dossier", id="d1",
                                             input={"province": "河北", "sections": ["Q7"]})])
        return _Resp("end_turn", [_Block("text", text="4h 为 133.3 元/kW·年")])


def test_quant_agent_has_policy_tools(monkeypatch):
    import services.bess_map.headless_agent as quant
    pd._CACHE.clear()
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "# 河北南网\n\n## Q7 储能\n\n- 4h 133.3\n")
    client = _QuantScripted()
    patches = [
        patch("shared.anthropic_client.make_client", return_value=client),
        patch("services.knowledge_pool.expert_memory.get_relevant_insights", return_value=[]),
        patch("services.knowledge_pool.expert_memory.inject_expert_memory", return_value=""),
        patch("services.knowledge_pool.expert_memory.extract_spot_insights", return_value=None),
        patch("services.knowledge_pool.advanced_retrieval.retrieve_for_agent", return_value=""),
        patch("services.knowledge_pool.vault_reader.retrieve_vault_context", return_value=""),
    ]
    for p in patches:
        p.start()
    try:
        out = quant.run_bess_map_query("河北4h 储能容量单价多少？", api_key="k", pg_url="sqlite://")
    finally:
        for p in patches:
            p.stop()
        pd._CACHE.clear()
    assert out == "4h 为 133.3 元/kW·年"
    first = client.calls[0]
    assert {"get_province_dossier", "get_sysopfee"} <= {t["name"] for t in first["tools"]}
    assert "get_province_dossier FIRST" in first["system"]
    result = client.calls[1]["messages"][-1]["content"][0]["content"]
    assert json.loads(result)["province"] == "河北南网" and "133.3" in json.loads(result)["text"]


def test_headless_trader_reads_reviewed_trader_note():
    import inspect
    from services.mengxi_trading import headless_agent
    from shared.agent_notes import reviewed_notes
    assert 'reviewed_notes("trader")' in inspect.getsource(headless_agent.run_mengxi_query)
    block, _ = reviewed_notes("trader")
    assert "时标口径" in block


def test_agent_notes_prefer_live_vault_copy(monkeypatch):
    import services.hermes.province_dossier as pd_
    from services.hermes import policy_tools
    monkeypatch.setattr(pd_, "read_dossier", lambda province, path="": "---\nexported_ids: [7]\n---\n# T\n- 实时版本")
    assert "实时版本" in policy_tools.agent_notes_block("trader")
    monkeypatch.setattr(pd_, "read_dossier", lambda province, path="": "")  # vault unreachable -> shipped file
    assert "时标口径" in policy_tools.agent_notes_block("trader")


def test_all_three_headless_agents_load_their_notes():
    import inspect
    from services.hermes import market_agent_bridge
    from services.bess_map import headless_agent as quant
    from services.mengxi_trading import headless_agent as trader
    assert 'agent_notes_block("strategist")' in inspect.getsource(market_agent_bridge)
    assert 'agent_notes_block("quant")' in inspect.getsource(quant)
    assert 'agent_notes_block("trader")' in inspect.getsource(trader)
