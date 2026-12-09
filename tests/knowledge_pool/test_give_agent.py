"""给 agent harvest: parse lane notes, route, dedupe, and feed the weekly 认知 draft."""
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from services.knowledge_pool import beliefs as bl
from services.knowledge_pool import give_agent as ga
from services.knowledge_pool import librarian as lib
from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_writer as vw

NOW = datetime(2026, 12, 13, 12, 30, tzinfo=timezone.utc)

NOTE = """# 河北群 2026-12-08

正文 [correction] 不在 给 agent 段里，不算。

## 给 agent
- [correction] investment 河北南网 2026-08 系统运行费无有效数据 → 0.0329 是 2025-08 的值 (DB row 1037)
- [rule] trading T = 附件三 固定充放电时段 · 乌海另算 (since 2026-12-06)
- [belief] investment+trading 储能容量电价长期化是投资窗口
- 普通的一行不算

## 下一段
- [rule] investment 这条在段外，不算
"""


def test_parse_items_section_only():
    items = ga.parse_items(NOTE)
    assert [(i["kind"], i["agent"]) for i in items] == [
        ("correction", "investment"), ("rule", "trading"), ("belief", "investment"), ("belief", "trading")]
    assert "段外" not in json.dumps(items, ensure_ascii=False)
    assert ga.parse_items("no section") == []


def test_route():
    provs = ["河北", "陕西", "蒙西"]
    assert ga.route({"agent": "investment", "statement": "河北南网 8 月无数据"}, provs) == "省份-河北南网"
    assert ga.route({"agent": "investment", "statement": "通用规则"}, provs) == "工作反馈-投资"
    assert ga.route({"agent": "trading", "statement": "蒙西 T 规则"}, provs) == "工作反馈-交易"


class LaneGraph:
    """work/<lane>/ listings + files; records every path listed."""

    def __init__(self, seen=()):
        self.listed = []
        self.files = {"etrm/bess-platform/work/04_investment_policy/河北群_20261208.md": NOTE,
                      "etrm/bess-platform/work/04_investment_policy/CLAUDE.md": NOTE,
                      "etrm/bess-platform/work/05_asset_management/old.md": NOTE.replace("0.0329", "9.9")}
        self.state = json.dumps({"seen": list(seen)})

    def list_items(self, folder):
        self.listed.append(folder)
        if folder.endswith("04_investment_policy"):
            return [{"name": "河北群_20261208.md", "lastModifiedDateTime": "2026-12-08T03:00:00Z"},
                    {"name": "CLAUDE.md", "lastModifiedDateTime": "2026-12-09T03:00:00Z"},
                    {"name": "tea", "folder": {}}]
        if folder.endswith("05_asset_management"):
            return [{"name": "old.md", "lastModifiedDateTime": "2026-09-01T00:00:00Z"}]
        if "work/" in folder:
            return []
        return [{"name": "Q7 储能价差与调频收益.md"}]

    def read_file_by_path(self, path):
        if path.endswith(ga.STATE_FILE):
            return self.state.encode()
        if path in self.files:
            return self.files[path].encode()
        raise RuntimeError("404")


def test_harvest_lanes_recency_dedupe():
    g = LaneGraph()
    items, errors = ga.harvest(g, "etrm/bess-platform/knowledge", now=NOW)
    assert errors == []
    assert not any("03_hr_org" in f or "09_management" in f for f in g.listed)
    assert {i["source"] for i in items} == {"work/04_investment_policy/河北群_20261208.md"}  # CLAUDE.md, stale old.md skipped
    assert len(items) == 4 and items[0]["confidence"] == "高" and items[2]["confidence"] == "中"
    g2 = LaneGraph(seen=[items[0]["hash"]])
    items2, _ = ga.harvest(g2, "etrm/bess-platform/knowledge", now=NOW)
    assert len(items2) == 3


class FakeConn:
    def __init__(self):
        self.closed = False

    def cursor(self):
        conn = self

        class C:
            def execute(self, sql, args=None):
                self.rows = []

            def fetchall(self):
                return []

            def close(self):
                pass
        return C()

    def close(self):
        self.closed = True


@pytest.fixture
def env(monkeypatch):
    uploads = []
    g = LaneGraph()

    def fake_upload(area, filename, text, if_match=None):
        uploads.append(dict(path=f"{area}/{filename}", text=text))
        return {"path": f"{area}/{filename}", "etag": "e"}

    monkeypatch.setattr(vw, "_upload_item", fake_upload)
    monkeypatch.setattr(vw, "_client", lambda: g)
    monkeypatch.setattr(lib, "_connect", lambda url: FakeConn())
    monkeypatch.setattr(lib, "_read", lambda conn, sql, args: [])
    monkeypatch.setattr(lib, "_existing_etag", lambda path: (False, None))
    monkeypatch.setattr(lr, "load_rules", lambda: lr.Rules(dict(lr.DEFAULTS), "", None))
    return SimpleNamespace(uploads=uploads, graph=g)


def test_work_items_alone_make_a_draft_and_merge_cleanly(env):
    out = bl.build_weekly_draft("pg", "", now=NOW, client=None)   # no insights → no LLM needed
    assert out["error"] is None and out["items"] == 4 and out["work_items"] == 4
    draft = next(u for u in env.uploads if u["path"].startswith("认知/_drafts/"))["text"]
    assert "→ 认知/省份-河北南网" in draft and "→ 认知/工作反馈-交易" in draft and "→ 认知/工作反馈-投资" in draft
    assert "（纠错）" in draft and "⇒ 0.0329" in draft and "`work/04_investment_policy/河北群_20261208.md`" in draft
    state = next(u for u in env.uploads if u["path"] == f"{ga.STATE_AREA}/{ga.STATE_FILE}")
    assert len(json.loads(state["text"])["seen"]) == 4
    # Owner ticks everything: every line must parse back to its page with the full statement.
    ticked = draft.replace("- [ ] (B-", "- [x] (B-")
    items, rejected = bl.parse_ticked_items(ticked)
    assert rejected == [] and len(items) == 4
    corr = next(i for i in items if i["page"] == "省份-河北南网")
    assert corr["statement"].endswith("(DB row 1037)") and corr["confidence"] == "高"
    rule = next(i for i in items if i["page"] == "工作反馈-交易" and "附件三" in i["statement"])
    assert "乌海另算" in rule["statement"]
    assert bl.MEMORY_APPS["工作反馈-交易"] == ["mengxi_trader"]


def test_nothing_new_still_skips(env, monkeypatch):
    monkeypatch.setattr(ga, "harvest", lambda c, r, now=None: ([], []))
    out = bl.build_weekly_draft("pg", "", now=NOW, client=None)
    assert out["skipped"] == "无新洞见" and not env.uploads
