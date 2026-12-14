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
    assert llm.calls[0]["model"] == "claude-sonnet-4-6" and llm.calls[0]["max_tokens"] == 12000
    assert "山东页" in llm.calls[0]["messages"][0]["content"]
    assert "最多 25 条" in llm.calls[0]["messages"][0]["content"]


def test_json_fences_stripped(env):
    env.conn.insights = [_ins(1)]
    llm = FakeLLM("```json\n" + json.dumps(_payload(1), ensure_ascii=False) + "\n```")
    assert bl.build_weekly_draft("pg", "", now=NOW, client=llm)["items"] == 1


def test_bad_json_sets_error(env):
    env.conn.insights = [_ins(1)]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM("not json"))
    assert out["error"] and not env.uploads


def test_truncated_output_sets_error(env):
    env.conn.insights = [_ins(1)]
    llm = FakeLLM('{"items":[{"statement":"截')
    llm._create = lambda **kw: SimpleNamespace(content=[SimpleNamespace(text='{"items":[')], stop_reason="max_tokens")
    llm.messages = SimpleNamespace(create=llm._create)
    out = bl.build_weekly_draft("pg", "", now=NOW, client=llm)
    assert out["error"] == "LLM 输出被截断（max_tokens）" and not env.uploads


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


# ── Task 4: merge reviewed drafts into 认知 pages + agent_memory mirror ─────────

class _HTTPError(Exception):
    def __init__(self, status):
        super().__init__(f"{status} error")
        self.response = SimpleNamespace(status_code=status)


ROOT = vw.VAULT_ROOT


class MergeGraph:
    """In-memory vault: {vault-relative path: text}; eTags bump on every write."""

    def __init__(self):
        self.files, self.etags, self.reads, self.moves = {}, {}, [], []
        self.list_error = None
        self.read_errors = set()
        self.hidden = set()  # present in the vault but missing from listings
        self._n = 0

    def put(self, path, text):
        self._n += 1
        self.files[path] = text
        self.etags[path] = f"etag{self._n}"

    def _rel(self, full):
        assert full.startswith(ROOT + "/")
        return full[len(ROOT) + 1:]

    def list_items(self, folder):
        if self.list_error:
            raise self.list_error
        rel = self._rel(folder) + "/"
        out = [{"name": p[len(rel):], "file": {}} for p in self.files
               if p.startswith(rel) and "/" not in p[len(rel):] and p not in self.hidden]
        if not out and not any(p.startswith(rel) for p in self.files):
            raise _HTTPError(404)
        return out

    def _get(self, url, params=None):
        from urllib.parse import unquote
        rel = unquote(url.split("/me/drive/root:/", 1)[1])
        rel = self._rel(rel)
        if rel in self.read_errors:
            raise _HTTPError(500)
        if rel not in self.files:
            raise _HTTPError(404)
        return {"eTag": self.etags[rel]}

    def read_file_by_path(self, full):
        rel = self._rel(full)
        self.reads.append(rel)
        if rel in self.read_errors:
            raise _HTTPError(500)
        if rel not in self.files:
            raise _HTTPError(404)
        return self.files[rel].encode()

    def move_item(self, full, dest):
        rel, d = self._rel(full), self._rel(dest)
        self.moves.append((rel, d))
        text = self.files.pop(rel)
        self.etags.pop(rel)
        self.put(f"{d}/{rel.rsplit('/', 1)[1]}", text)
        return {}


class MemCursor:
    def __init__(self, conn):
        self.conn, self._rows = conn, []

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        c = self.conn
        if c.fail_insert and s.startswith("INSERT INTO marketdata.agent_memory"):
            raise RuntimeError("db down")
        if s.startswith("INSERT INTO marketdata.agent_memory"):
            app, subject, content, source, app2, source2 = params
            assert (app, source) == (app2, source2)
            if not any(r["app"] == app and r["source"] == source and r["active"] for r in c.memory):
                c.memory.append(dict(id=len(c.memory) + 1, app=app, category="approved_belief",
                                     subject=subject, content=content, source=source, active=True))
        elif s.startswith("SELECT id, subject, source FROM marketdata.agent_memory"):
            assert "approved_belief" in s and "active" in s
            self._rows = [(r["id"], r["subject"], r["source"]) for r in c.memory
                          if r["category"] == "approved_belief" and r["active"]
                          and r["source"].startswith("认知:")]
        elif s.startswith("UPDATE marketdata.agent_memory SET active = FALSE"):
            for r in c.memory:
                if r["id"] in params[0]:
                    r["active"] = False
        else:
            raise AssertionError(s[:80])

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class MemConn:
    def __init__(self):
        self.memory, self.commits, self.fail_insert = [], 0, False

    def cursor(self):
        return MemCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


DRAFT = "认知/_drafts/2026-W49.md"
TODAY = "2026-12-07"


def _draft(lines, status="reviewed"):
    return ("---\nnote_type: belief_draft\nweek: 2026-W49\nreview_status: " + status +
            "\n---\n\n# 2026-W49 认知草稿\n\n" + "\n".join(lines) + "\n\n## 图书管理员的问题\n\n- 其他\n")


@pytest.fixture
def menv(monkeypatch):
    g = MergeGraph()
    conn = MemConn()
    uploads, conflicts, created_meanwhile = [], set(), set()

    def fake_upload(area, filename, text, if_match=None, conflict_behavior="replace"):
        path = f"{area}/{filename}"
        uploads.append(dict(path=path, text=text, if_match=if_match,
                            conflict_behavior=conflict_behavior))
        if path in conflicts or (if_match and g.etags.get(path) != if_match):
            vw.last_error = "HTTPError: 412 uploading"
            return None
        if conflict_behavior == "fail" and (path in g.files or path in created_meanwhile):
            vw.last_error = "HTTPError: 409 uploading"
            return None
        g.put(path, text)
        vw.last_error = None
        return {"path": path, "etag": g.etags[path]}

    monkeypatch.setattr(vw, "_upload_item", fake_upload)
    monkeypatch.setattr(vw, "_client", lambda: g)
    return SimpleNamespace(g=g, conn=conn, uploads=uploads, conflicts=conflicts,
                           created_meanwhile=created_meanwhile)


def _merge(menv):
    return bl.merge_reviewed(menv.conn, today=TODAY)


def test_parse_ticked_items_tolerates_edits():
    text = _draft([
        "- [x] (B-2026W49-01) 改写后的结论 · 置信度:高 · → 认知/省份-山东",
        "  证据: [[sources/a]] #新增",
        "- [X] (B-2026W49-02) 没有置信度 → 认知/省份-山西.md",
        "-  [x]  (B-2026W49-03)   多余空格   ·  置信度:中  ·  →   认知/专题-Q7 储能价差与调频收益  ",
        "- [ ] (B-2026W49-04) 没勾选 · 置信度:高 · → 认知/省份-山东",
        "- [x] (B-2026W49-05) 草稿区 · 置信度:高 · → 认知/_drafts/x",
        "- [x] (B-2026W49-06) 上跳 · 置信度:高 · → ../x",
        "- [x] (B-2026W49-07) 错目录 · 置信度:高 · → provinces/山东",
    ])
    items, rejected = bl.parse_ticked_items(text)
    assert items == [
        {"id": "B-2026W49-01", "statement": "改写后的结论", "confidence": "高", "page": "省份-山东"},
        {"id": "B-2026W49-02", "statement": "没有置信度", "confidence": "—", "page": "省份-山西"},
        {"id": "B-2026W49-03", "statement": "多余空格", "confidence": "中",
         "page": "专题-Q7 储能价差与调频收益"},
    ]
    assert len(rejected) == 3
    assert all(any(i in r for r in rejected) for i in ("B-2026W49-05", "B-2026W49-06", "B-2026W49-07"))


def test_unparsable_ticked_line_is_rejected(menv):
    text = _draft([
        "- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
        "- [x] 主人新写的一条，没有编号 → 认知/省份-山东",
        "- [X] (B-2026W49) 编号被改坏 → 认知/省份-山东",
        "  - [x] 缩进的行不算",
        "- [ ] 未勾选的坏行也不算",
    ])
    items, rejected = bl.parse_ticked_items(text)
    assert [it["id"] for it in items] == ["B-2026W49-01"]
    assert len(rejected) == 2 and all(r.endswith("无法解析") for r in rejected)
    assert "主人新写的一条" in rejected[0] and "编号被改坏" in rejected[1]
    menv.g.put(DRAFT, text)
    out = _merge(menv)
    assert out["merged"] == 1 and len(out["rejected"]) == 2
    assert all(r.startswith("2026-W49.md: ") for r in out["rejected"])
    assert out["archived"] == 1  # drafts with rejections are still archived


def test_draft_not_reviewed_is_untouched(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论 · 置信度:高 · → 认知/省份-山东"], "draft"))
    out = _merge(menv)
    assert out["drafts"] == 0 and out["merged"] == 0
    assert menv.g.reads == [DRAFT] and not menv.g.moves and not menv.uploads
    assert DRAFT in menv.g.files


def test_merge_creates_page_and_changelog(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    out = _merge(menv)
    assert out["drafts"] == 1 and out["merged"] == 1 and out["conflicts"] == 0
    up = menv.uploads[0]
    assert up["path"] == "认知/省份-山东.md" and up["if_match"] is None
    assert up["conflict_behavior"] == "fail"
    assert "认知/_archive/2026-W49.md" in menv.g.files and DRAFT not in menv.g.files
    page = menv.g.files["认知/省份-山东.md"]
    assert page.startswith("---\nnote_type: belief_page\nscope: 省份-山东\nreview_status: reviewed\n---")
    assert "## 认知\n\n- 结论甲（B-2026W49-01 · 置信度:高 · 2026-12-07）" in page
    assert "## 变更记录\n\n- 2026-12-07 新增 B-2026W49-01" in page


def test_merge_into_existing_page_keeps_owner_text():
    page = ("---\nnote_type: belief_page\nscope: 省份-山东\nreview_status: reviewed\n---\n\n# 省份-山东\n\n"
            "## 认知\n\n- 主人手写（B-2026W48-01 · 置信度:中 · 2026-11-30）\n\n## 我的笔记\n\n随手记\n\n"
            "## 变更记录\n\n- 2026-11-30 新增 B-2026W48-01\n")
    items = [{"id": "B-2026W49-01", "statement": "新结论", "confidence": "高", "page": "省份-山东"},
             {"id": "B-2026W48-01", "statement": "重复", "confidence": "高", "page": "省份-山东"}]
    out = bl.merge_into_page(page, "省份-山东", items, TODAY)
    assert "主人手写" in out and "随手记" in out and "重复" not in out
    assert ("- 主人手写（B-2026W48-01 · 置信度:中 · 2026-11-30）\n"
            "- 新结论（B-2026W49-01 · 置信度:高 · 2026-12-07）\n\n## 我的笔记") in out
    assert out.endswith("- 2026-11-30 新增 B-2026W48-01\n- 2026-12-07 新增 B-2026W49-01\n")


def test_merge_skips_ids_already_present(menv):
    menv.g.put("认知/省份-山东.md", bl.merge_into_page(None, "省份-山东", [
        {"id": "B-2026W49-01", "statement": "结论甲", "confidence": "高", "page": "省份-山东"}], "2026-12-06"))
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 结论乙 · 置信度:中 · → 认知/省份-山东"]))
    etag = menv.g.etags["认知/省份-山东.md"]
    out = _merge(menv)
    assert out["merged"] == 1 and out["skipped_existing"] == 1
    assert menv.uploads[0]["if_match"] == etag
    page = menv.g.files["认知/省份-山东.md"]
    assert page.count("B-2026W49-01") == 2 and page.count("B-2026W49-02") == 2  # bullet + changelog


def test_merge_conflict_keeps_draft(menv):
    menv.g.put("认知/省份-山东.md", bl.merge_into_page(None, "省份-山东", [], "2026-12-06"))
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 结论乙 · 置信度:高 · → 认知/省份-山西"]))
    menv.conflicts.add("认知/省份-山东.md")
    out = _merge(menv)
    assert out["conflicts"] == 1 and out["merged"] == 1 and not out["errors"]
    assert "B-2026W49-02" in menv.g.files["认知/省份-山西.md"]
    assert "B-2026W49-01" not in menv.g.files["认知/省份-山东.md"]
    assert not menv.g.moves and DRAFT in menv.g.files
    menv.conflicts.clear()
    menv.uploads.clear()
    out = _merge(menv)
    assert out["conflicts"] == 0 and out["merged"] == 1 and out["skipped_existing"] == 1
    assert [u["path"] for u in menv.uploads] == ["认知/省份-山东.md"]
    assert menv.g.files["认知/省份-山西.md"].count("B-2026W49-02") == 2
    assert menv.g.moves == [(DRAFT, "认知/_archive")]


def test_new_page_409_counts_as_conflict(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    menv.created_meanwhile.add("认知/省份-山东.md")  # owner creates the page during our write
    out = _merge(menv)
    assert out["conflicts"] == 1 and out["merged"] == 0 and not out["errors"]
    assert menv.uploads[0]["conflict_behavior"] == "fail"
    assert not menv.g.moves and DRAFT in menv.g.files and not menv.conn.memory


def test_deleted_belief_not_remirrored_on_remerge(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 结论乙 · 置信度:高 · → 认知/省份-山西"]))
    menv.conflicts.add("认知/省份-山西.md")  # keeps the draft un-archived
    _merge(menv)
    assert DRAFT in menv.g.files and len(menv.conn.memory) == 2
    page = menv.g.files["认知/省份-山东.md"]
    menv.g.put("认知/省份-山东.md",
               "\n".join(ln for ln in page.split("\n") if not ln.startswith("- 结论甲（")))
    _merge(menv)  # sync deactivates the deleted belief
    assert not any(r["active"] for r in menv.conn.memory)
    menv.conflicts.clear()
    out = _merge(menv)
    assert out["skipped_existing"] == 1 and out["archived"] == 1
    # No new 01 rows at all (the trailing sync would hide a re-insert by deactivating it again).
    assert sum(r["source"] == "认知:B-2026W49-01" for r in menv.conn.memory) == 2
    assert not any(r["active"] and r["source"] == "认知:B-2026W49-01" for r in menv.conn.memory)
    assert {r["source"] for r in menv.conn.memory if r["active"]} == {"认知:B-2026W49-02"}


def test_merged_draft_moved_to_archive(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 越界 · 置信度:高 · → ../x"]))
    out = _merge(menv)
    assert out["archived"] == 1 and len(out["rejected"]) == 1
    assert DRAFT not in menv.g.files and "认知/_archive/2026-W49.md" in menv.g.files


def test_mirror_inserts_agent_memory_once(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 蒙西结论 · 置信度:高 · → 认知/省份-蒙西"]))
    _merge(menv)
    rows = {(r["app"], r["subject"], r["content"], r["source"]) for r in menv.conn.memory}
    assert rows == {
        ("spot_market", "省份-山东", "结论甲", "认知:B-2026W49-01"),
        ("bess_map", "省份-山东", "结论甲", "认知:B-2026W49-01"),
        ("spot_market", "省份-蒙西", "蒙西结论", "认知:B-2026W49-02"),
        ("bess_map", "省份-蒙西", "蒙西结论", "认知:B-2026W49-02"),
        ("mengxi_trader", "省份-蒙西", "蒙西结论", "认知:B-2026W49-02"),
    }
    assert all(r["category"] == "approved_belief" and r["active"] for r in menv.conn.memory)
    # A second pass over the same items inserts nothing new.
    bl._mirror(menv.conn, "省份-山东", [{"id": "B-2026W49-01", "statement": "结论甲",
                                        "confidence": "高", "page": "省份-山东"}])
    assert len(menv.conn.memory) == 5


def test_mirror_failure_keeps_draft(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    menv.conn.fail_insert = True
    out = _merge(menv)
    assert out["errors"] and not menv.g.moves
    menv.conn.fail_insert = False
    out = _merge(menv)
    assert out["skipped_existing"] == 1 and out["archived"] == 1 and len(menv.conn.memory) == 2


def test_sync_deactivates_removed_beliefs(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东",
                              "- [x] (B-2026W49-02) 结论乙 · 置信度:高 · → 认知/省份-山西"]))
    _merge(menv)
    page = menv.g.files["认知/省份-山东.md"]
    # Owner deletes only the bullet in Obsidian; the 变更记录 line keeps the id.
    edited = "\n".join(ln for ln in page.split("\n") if not ln.startswith("- 结论甲（"))
    assert "新增 B-2026W49-01" in edited and "结论甲（" not in edited
    menv.g.put("认知/省份-山东.md", edited)
    menv.g.files.pop("认知/省份-山西.md")
    out = bl.sync_belief_memory(menv.conn)
    assert out["deactivated"] == 4
    assert not any(r["active"] for r in menv.conn.memory)


def test_sync_page_without_belief_section_touches_nothing(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    _merge(menv)
    menv.g.put("认知/省份-山东.md", "# 省份-山东\n\n主人重写了整页\n")
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 0
    menv.g.put("认知/省份-山东.md", "")
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 0
    assert all(r["active"] for r in menv.conn.memory)


def test_sync_page_read_error_touches_nothing(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    _merge(menv)
    menv.g.put("认知/省份-山东.md", "被清空")
    menv.g.read_errors.add("认知/省份-山东.md")
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 0
    assert all(r["active"] for r in menv.conn.memory)


def test_sync_listing_failure_deactivates_nothing(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    _merge(menv)
    menv.g.files.pop("认知/省份-山东.md")
    menv.g.list_error = _HTTPError(503)
    out = bl.sync_belief_memory(menv.conn)
    assert out["deactivated"] == 0 and out["error"]
    assert all(r["active"] for r in menv.conn.memory)


def test_sync_unlisted_page_not_404_keeps_rows(menv):
    menv.g.put(DRAFT, _draft(["- [x] (B-2026W49-01) 结论甲 · 置信度:高 · → 认知/省份-山东"]))
    _merge(menv)
    menv.g.hidden.add("认知/省份-山东.md")  # listing incomplete, page still there
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 0
    menv.g.read_errors.add("认知/省份-山东.md")  # page check errors
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 0
    assert all(r["active"] for r in menv.conn.memory)
    menv.g.read_errors.clear()
    menv.g.files.pop("认知/省份-山东.md")  # confirmed 404 -> deactivated
    assert bl.sync_belief_memory(menv.conn)["deactivated"] == 2


def test_move_item_creates_destination_and_patches(monkeypatch):
    from services.hermes import onedrive_client as oc
    c = oc.OneDriveClient.__new__(oc.OneDriveClient)
    monkeypatch.setattr(c, "_headers", lambda: {"Authorization": "Bearer t"})
    created, patched = [], []

    def fake_get(url, params=None):
        raise oc.requests.HTTPError("404", response=SimpleNamespace(status_code=404))

    monkeypatch.setattr(c, "_get", fake_get)
    monkeypatch.setattr(c, "create_folder",
                        lambda parent, name: created.append((parent, name)) or {"id": "NEWF"})

    def fake_patch(url, headers=None, json=None, timeout=None):
        patched.append((url, json))
        return SimpleNamespace(ok=True, json=lambda: {"id": "x"})

    monkeypatch.setattr(oc.requests, "patch", fake_patch)
    c.move_item(f"{ROOT}/认知/_drafts/2026-W49.md", f"{ROOT}/认知/_archive")
    assert created == [(f"{ROOT}/认知", "_archive")]
    url, body = patched[0]
    assert url.endswith("/me/drive/root:/etrm/bess-platform/knowledge/%E8%AE%A4%E7%9F%A5/_drafts/2026-W49.md"
                        "?@microsoft.graph.conflictBehavior=rename")
    assert body == {"parentReference": {"id": "NEWF"}}


def test_move_item_existing_destination_uses_its_id(monkeypatch):
    from services.hermes import onedrive_client as oc
    c = oc.OneDriveClient.__new__(oc.OneDriveClient)
    monkeypatch.setattr(c, "_headers", lambda: {"Authorization": "Bearer t"})
    monkeypatch.setattr(c, "_get", lambda url, params=None: {"id": "ARCH"})
    monkeypatch.setattr(c, "create_folder", lambda *a: pytest.fail("must not create"))
    patched = []
    monkeypatch.setattr(oc.requests, "patch", lambda url, headers=None, json=None, timeout=None:
                        patched.append((url, json)) or SimpleNamespace(ok=True, json=lambda: {}))
    c.move_item(f"{ROOT}/认知/_drafts/2026-W49.md", f"{ROOT}/认知/_archive")
    url, body = patched[0]
    assert "?@microsoft.graph.conflictBehavior=rename" in url and "%40" not in url
    assert body == {"parentReference": {"id": "ARCH"}}


class ToolLLM(FakeLLM):
    """Returns a submit_beliefs tool_use block (structured args), the way the API answers a forced tool call."""
    def _create(self, **kw):
        self.calls.append(kw)
        return SimpleNamespace(stop_reason="tool_use",
                               content=[SimpleNamespace(type="tool_use", name="submit_beliefs", input=self.payload)])


def test_forced_tool_call_survives_chinese_quotes(env):
    """2026-12-13 W50 draft died on JSONDecodeError: an unescaped “"十五五"” inside a statement.
    With a forced tool call the payload arrives as structured arguments — quotes cannot break it."""
    env.conn.insights = [_ins(1)]
    p = _payload(1); p["items"][0]["statement"] = '山东"十五五"新增储能规划提速'
    llm = ToolLLM(p)
    out = bl.build_weekly_draft("pg", "", now=NOW, client=llm)
    assert out["items"] == 1 and out["error"] is None
    assert '山东"十五五"新增储能规划提速' in env.uploads[0]["text"]
    kw = llm.calls[0]
    assert kw["tool_choice"] == {"type": "tool", "name": "submit_beliefs"}
    assert kw["tools"][0]["name"] == "submit_beliefs"


def test_text_reply_still_parsed_as_fallback(env):
    env.conn.insights = [_ins(1)]
    out = bl.build_weekly_draft("pg", "", now=NOW, client=FakeLLM(_payload(1)))
    assert out["items"] == 1 and out["error"] is None
