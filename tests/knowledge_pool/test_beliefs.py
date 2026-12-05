"""Weekly 认知 draft: insights -> Sonnet -> draft note with evidence + librarian questions."""
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.knowledge_pool import beliefs as bl
from services.knowledge_pool import librarian as lib
from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_writer as vw

UTC = timezone.utc
NOW = datetime(2026, 12, 6, 4, 30, tzinfo=UTC)  # Sunday 12:30 CST -> 2026-W49


class FakeCursor:
    def __init__(self, conn):
        self.conn, self._rows = conn, []

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        c = self.conn
        if s.startswith("SELECT id, insight_text"):
            c.insight_queries.append(params)
            self._rows = [r for r in c.insights if r[4] in params[1]]
        elif s.startswith("SELECT doc_id, path FROM staging.vault_notes"):
            self._rows = [(d, p) for d, p in c.ledger_docs.items() if d in params[0]]
        elif s.startswith("SELECT path, doc_id FROM staging.vault_notes"):
            self._rows = list(c.week_rows)
        elif s.startswith("SELECT id, file_name"):
            self._rows = [tuple(d.get(k) for k in lib._DOC_COLS) for d in c.docs if d["id"] in params[0]]
        else:
            raise AssertionError(s[:80])

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.insights, self.ledger_docs, self.week_rows, self.docs = [], {}, [], []
        self.insight_queries = []
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        pass

    def close(self):
        self.closed = True


class FakeLLM:
    def __init__(self, payload):
        self.calls = []
        self.payload = payload
        self.messages = SimpleNamespace(create=self._create)

    def _create(self, **kw):
        self.calls.append(kw)
        t = self.payload if isinstance(self.payload, str) else json.dumps(self.payload, ensure_ascii=False)
        return SimpleNamespace(content=[SimpleNamespace(text=t)])


class FakeGraph:
    def list_items(self, folder):
        return [{"name": "Q7 储能价差与调频收益.md"}, {"name": "_index.md"}, {"name": "数据总览.md"}]

    def read_file_by_path(self, path):
        if path.endswith("省份-山东.md"):
            return "山东页".encode()
        raise RuntimeError("404")


def _ins(i, prov="山东", conf="high", docs=(10,)):
    return (i, f"洞见{i}", "market_view", prov, conf, list(docs))


@pytest.fixture
def env(monkeypatch):
    conn = FakeConn()
    uploads = []

    def fake_upload(area, filename, text, if_match=None):
        uploads.append(dict(path=f"{area}/{filename}", text=text))
        return {"path": f"{area}/{filename}", "etag": "e"}

    monkeypatch.setattr(vw, "_upload_item", fake_upload)
    monkeypatch.setattr(vw, "_client", lambda: FakeGraph())
    monkeypatch.setattr(lib, "_connect", lambda url: conn)
    monkeypatch.setattr(lib, "_existing_etag", lambda path: (path in e.existing, None))
    monkeypatch.setattr(lr, "load_rules", lambda: e.rules)
    e = SimpleNamespace(conn=conn, uploads=uploads, existing=set(),
                        rules=lr.Rules(dict(lr.DEFAULTS), "", None))
    return e


def _payload(n=2, **extra):
    items = [{"statement": f"结论{i}", "confidence": "高", "page": "省份-山东", "tag": "新增",
              "insight_ids": [i]} for i in range(1, n + 1)]
    return {"items": items, "report": {"unsure": ["问题甲"], "proposed_rules": ["规则乙"],
                                       "useless_sources": ["来源丙"]}, **extra}


def test_iso_week_uses_cst():
    assert bl.iso_week(datetime(2026, 12, 6, 17, 0, tzinfo=UTC)) == "2026-W50"
    assert bl.iso_week(datetime(2026, 12, 6, 4, 30, tzinfo=UTC)) == "2026-W49"


def test_allowed_pages_excludes_index():
    pages = bl.allowed_pages(["Q7 储能价差与调频收益", "_index", "数据总览"])
    assert "省份-山东" in pages and "专题-Q7 储能价差与调频收益" in pages
    assert not any("_index" in p or "数据总览" in p for p in pages)


def test_draft_skipped_when_no_insights(env):
    llm = FakeLLM(_payload())
    out = bl.build_weekly_draft("pg", "", now=NOW, client=llm)
    assert out["skipped"] == "无新洞见" and not env.uploads and not llm.calls
    assert env.conn.closed


def test_draft_skipped_when_week_file_exists(env):
    env.existing.add("认知/_drafts/2026-W49.md")
    env.conn.insights = [_ins(1)]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(_payload()))
    assert out["skipped"] == "本周草稿已存在" and not env.uploads


def test_existence_check_error_writes_nothing(env, monkeypatch):
    def boom(path):
        raise RuntimeError("graph down")
    monkeypatch.setattr(lib, "_existing_etag", boom)
    env.conn.insights = [_ins(1)]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(_payload()))
    assert out["error"] and not env.uploads


def test_draft_render(env):
    env.conn.insights = [_ins(1, docs=(10, 11)), _ins(2, docs=(11,))]
    env.conn.ledger_docs = {10: "sources/2026/12/a.md"}
    llm = FakeLLM(_payload(2))
    out = bl.build_weekly_draft("pg", "", now=NOW, client=llm)
    assert out == {"path": "认知/_drafts/2026-W49.md", "items": 2, "skipped": None, "error": None}
    text = env.uploads[0]["text"]
    assert "note_type: belief_draft" in text and "week: 2026-W49" in text
    assert "review_status: draft" in text
    assert "勾选要保留的条目，可改写措辞或 → 目标页，完成后把 review_status 改为 reviewed" in text
    assert "- [ ] (B-2026W49-01) 结论1 · 置信度:高 · → 认知/省份-山东" in text
    assert "(B-2026W49-02)" in text
    assert "[[sources/2026/12/a]]" in text and "KB#11" in text and "#新增" in text
    assert llm.calls[0]["model"] == "claude-sonnet-4-6" and llm.calls[0]["max_tokens"] == 6000
    assert "山东页" in llm.calls[0]["messages"][0]["content"]


def test_json_fences_stripped(env):
    env.conn.insights = [_ins(1)]
    llm = FakeLLM("```json\n" + json.dumps(_payload(1), ensure_ascii=False) + "\n```")
    assert bl.build_weekly_draft("pg", "", now=NOW, client=llm)["items"] == 1


def test_bad_json_sets_error(env):
    env.conn.insights = [_ins(1)]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM("not json"))
    assert out["error"] and not env.uploads


def test_draft_respects_rules(env):
    env.rules = lr.Rules({**lr.DEFAULTS, "belief_min_confidence": "high", "belief_max_items": 1}, "", None)
    env.conn.insights = [_ins(1, conf="high"), _ins(2, conf="low")]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(_payload(2)))
    assert env.conn.insight_queries[0][1] == ["high"]
    assert out["items"] == 1
    assert "(B-2026W49-02)" not in env.uploads[0]["text"]


def test_llm_page_outside_allowed_list_dropped_to_report(env):
    env.conn.insights = [_ins(1)]
    pl = _payload(1)
    pl["items"].append({"statement": "越界", "confidence": "中", "page": "省份-火星",
                        "tag": "新增", "insight_ids": [1]})
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(pl))
    text = env.uploads[0]["text"]
    assert out["items"] == 1
    assert "→ 认知/省份-火星" not in text and "省份-火星: 越界" in text


def test_report_section(env):
    env.conn.insights = [_ins(1)]
    env.rules = lr.Rules(dict(lr.DEFAULTS),
                         "## 待确认规则\n- [待确认 2026-12-01] a\n- [待确认 2026-12-02] b", None)
    env.conn.docs = [
        dict(id=1, category="other", province="", region_province=None),
        dict(id=2, category="policy", province="", region_province=None),
        dict(id=3, category="other", province="山东", region_province=None),
    ]
    env.conn.week_rows = [("sources/2026/12/u.md", 1), ("sources/2026/12/p.md", 2),
                          ("sources/2026/12/s.md", 3)]
    bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(_payload(1)))
    text = env.uploads[0]["text"]
    assert "## 图书管理员的问题" in text
    assert "本周未归类笔记: 1" in text and "[[sources/2026/12/u]]" in text
    assert "p]]" not in text.split("## 图书管理员的问题")[1].replace("proposed", "")
    assert "待确认规则: 2 条" in text
    assert "问题甲" in text and "规则乙" in text and "来源丙" in text
