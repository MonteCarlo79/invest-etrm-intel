"""News → province dossier fast path (2026-12-12).

A NEW article with relevance >= 8 and a dossier province triggers ONE incremental dossier update for that
province the same day, with the triggering doc ids passed as must-cite context. Since 2026-12-17 the update is
adopted automatically (old version archived, changes in the weekly memo provinces/_采纳备忘/).
"""
from datetime import datetime, timedelta, timezone

import pytest

from services.hermes import province_dossier as pd

CST = timezone(timedelta(hours=8))
TODAY = datetime.now(CST)


def _item(doc_id, prov, rel, title="新疆新型储能装机规模超2500万千瓦", is_new=True):
    return {"doc_id": doc_id, "region_province": prov, "relevance": rel, "title": title,
            "source_name": "中国电力新闻网", "is_new": is_new}


class Feishu:
    def __init__(self):
        self.sent = []

    def send_text(self, to, text):
        self.sent.append((to, text))


@pytest.fixture
def calls(monkeypatch):
    rec = []

    def fake_refresh(prov, pg, key, only_if_new=False, must_cite_doc_ids=None):
        rec.append((prov, only_if_new, list(must_cite_doc_ids or [])))
        return f"{prov}：已自动采纳 2 处更新（新资料 1 篇；修订 0 · 新增 2）"

    monkeypatch.setattr(pd, "refresh", fake_refresh)
    monkeypatch.setattr(pd, "_last_checked", lambda prov: None)
    return rec


def test_high_relevance_province_article_triggers_one_refresh_with_doc_id(calls):
    fs = Feishu()
    out = pd.trigger_from_news([_item(11824, "新疆", 9)], "pg", "k", fs, "ou_x")
    assert calls == [("新疆", True, [11824])]                      # incremental mode, doc id as required context
    assert out["rebuilds"] == 1 and out["triggers"] == 1
    assert fs.sent == [("ou_x", "📁 新疆档案已自动采纳 2 处（含：新疆新型储能装机规模超2500万千瓦）— 改动见 "
                                f"knowledge/{pd.memo_path()}")]


def test_relevance_below_8_does_not_trigger(calls):
    assert pd.trigger_from_news([_item(1, "新疆", 7)], "pg", "k", Feishu(), "ou_x")["rebuilds"] == 0
    assert calls == []


def test_two_items_same_province_one_batched_refresh(calls):
    fs = Feishu()
    pd.trigger_from_news([_item(11824, "新疆", 9, "标题甲"), _item(11830, "新疆", 8, "标题乙")], "pg", "k", fs, "ou_x")
    assert calls == [("新疆", True, [11824, 11830])]
    assert len(fs.sent) == 1 and "标题甲" in fs.sent[0][1] and "标题乙" in fs.sent[0][1]


def test_only_new_articles_in_dossier_provinces_trigger(calls):
    items = [_item(1, "新疆", 9, is_new=False),            # already in the KB
             _item(2, "北京", 10),                          # no dossier for 北京
             _item(3, None, 10),                            # untagged
             _item(4, "江蘇", 9, "江苏某新闻"),             # traditional spelling normalised
             _item(5, "内蒙古（蒙西）", 9, "蒙西某新闻")]
    pd.trigger_from_news(items, "pg", "k", None, "")
    assert sorted(calls) == [("江苏", True, [4]), ("蒙西", True, [5])]


def test_province_already_updated_today_is_skipped(calls, monkeypatch):
    monkeypatch.setattr(pd, "_last_checked", lambda prov: TODAY)
    out = pd.trigger_from_news([_item(11824, "新疆", 9)], "pg", "k", Feishu(), "ou_x")
    assert calls == [] and out["skipped_today"] == 1


def test_update_from_earlier_day_does_not_block(calls, monkeypatch):
    monkeypatch.setattr(pd, "_last_checked", lambda prov: TODAY - timedelta(days=4))
    pd.trigger_from_news([_item(11824, "新疆", 9)], "pg", "k", None, "")
    assert len(calls) == 1


def test_no_feishu_when_no_draft_written(monkeypatch):
    monkeypatch.setattr(pd, "refresh", lambda *a, **k: "新疆：新资料 1 篇未带来新事实（提议 0 条，应用 0 条），未生成草稿")
    monkeypatch.setattr(pd, "_last_checked", lambda prov: None)
    fs = Feishu()
    out = pd.trigger_from_news([_item(11824, "新疆", 9)], "pg", "k", fs, "ou_x")
    assert fs.sent == [] and out["rebuilds"] == 0


def test_one_province_failing_does_not_stop_the_others(monkeypatch):
    def boom(prov, *a, **k):
        if prov == "新疆":
            raise RuntimeError("onedrive")
        return f"{prov}：已自动采纳 1 处更新（新资料 1 篇；修订 0 · 新增 1）"
    monkeypatch.setattr(pd, "refresh", boom)
    monkeypatch.setattr(pd, "_last_checked", lambda prov: None)
    out = pd.trigger_from_news([_item(1, "新疆", 9), _item(2, "山东", 9, "山东某新闻")], "pg", "k", None, "")
    assert out["rebuilds"] == 1 and out["errors"] == 1


def test_burst_is_capped(monkeypatch):
    seen = []
    monkeypatch.setattr(pd, "refresh", lambda prov, *a, **k: seen.append(prov) or f"{prov}：已自动采纳 1 处更新（新资料 1 篇；修订 0 · 新增 1）")
    monkeypatch.setattr(pd, "_last_checked", lambda prov: None)
    items = [_item(i, p, 9, f"t{p}") for i, p in enumerate(pd.DOSSIER_PROVINCES[:12], 1)]
    out = pd.trigger_from_news(items, "pg", "k", None, "")
    assert len(seen) == pd.MAX_TRIGGER_PROVINCES and out["deferred"] == 12 - pd.MAX_TRIGGER_PROVINCES


# ── refresh(must_cite_doc_ids=…) ────────────────────────────────────────────────

LIVE = "---\nupdated: 2026-12-09\n---\n# 新疆\n\n## 数据快照\n\n| a | b |\n\n## Q1 基本盘\n\n- 旧要点\n\n## 开放问题\n1. q\n"


def _patch_refresh(monkeypatch, docs_since=(), must=None, changes=(), written=None):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg, after_ts=None: list(docs_since))
    monkeypatch.setattr(pd, "kb_docs_by_id", lambda ids, pg: list(must or []))
    seen = {}

    def exc(docs, pg, must_ids=None):
        seen["docs"], seen["must"] = list(docs), set(must_ids or [])
        return "excerpt"
    monkeypatch.setattr(pd, "new_doc_excerpts", exc)
    monkeypatch.setattr(pd, "propose_changes", lambda *a: list(changes))
    monkeypatch.setattr(pd, "data_snapshot", lambda p, pg: "| 指标 | 数值 | 来源 |\n|---|---|---|\n| n | r | y |")
    monkeypatch.setattr(pd, "_latest_draft_built", lambda prov: None)
    monkeypatch.setattr(pd, "write_note", lambda path, text: (written.setdefault(path, text) if written is not None else True) or True)
    return seen


def test_must_cite_docs_force_a_rebuild_even_with_no_other_new_docs(monkeypatch):
    written = {}
    seen = _patch_refresh(monkeypatch, docs_since=[], must=[(11824, "新疆新型储能装机规模超2500万千瓦", "2026-12-10")],
                          changes=[{"qid": "Q1", "action": "add", "new_bullet": "储能装机超2500万千瓦（《新疆新型储能装机规模超2500万千瓦》，入库 2026-12-10）", "source_doc_id": 11824}],
                          written=written)
    out = pd.refresh("新疆", "pg", "k", only_if_new=True, must_cite_doc_ids=[11824])
    assert "已自动采纳 1 处更新" in out and "必引 1/1" in out
    assert seen["must"] == {11824} and seen["docs"][0][0] == 11824      # must-cite first (survives truncation)
    live = written["provinces/新疆.md"]                                  # adopted straight into the live dossier
    assert "储能装机超2500万千瓦" in live and "🆕" not in live and "draft_built" not in live and "kb_checked: " in live
    assert written[next(k for k in written if k.startswith("provinces/_archive/新疆-"))] == LIVE
    assert not any(k.startswith("provinces/_drafts/") for k in written)


def test_must_cite_merged_with_since_docs_without_duplicates(monkeypatch):
    seen = _patch_refresh(monkeypatch, docs_since=[(11824, "t", "2026-12-10"), (11830, "u", "2026-12-11")],
                          must=[(11824, "t", "2026-12-10")], changes=[])
    pd.refresh("新疆", "pg", "k", only_if_new=True, must_cite_doc_ids=[11824])
    assert [d[0] for d in seen["docs"]] == [11824, 11830]


def test_uncited_must_doc_is_reported(monkeypatch):
    _patch_refresh(monkeypatch, must=[(1, "甲", "2026-12-10"), (2, "乙", "2026-12-10")],
                   changes=[{"qid": "Q1", "action": "add", "new_bullet": "x（《甲》，入库 2026-12-10）", "source_doc_id": 1}])
    out = pd.refresh("新疆", "pg", "k", only_if_new=True, must_cite_doc_ids=[1, 2])
    assert "必引 1/2" in out


def test_must_cite_with_unreadable_live_dossier_never_writes(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "")
    monkeypatch.setattr(pd, "write_note", lambda *a: (_ for _ in ()).throw(AssertionError("no write")))
    assert "读取失败" in pd.refresh("新疆", "pg", "k", only_if_new=True, must_cite_doc_ids=[1])


# ── Sunday job: skip a province already drafted, unless newer docs arrived ─────────

def test_sunday_skips_when_draft_exists_and_no_docs_after_it(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "_latest_draft_built", lambda prov: ("新疆-2026-12-12.md", TODAY))
    calls = []

    def docs(p, since, pg, after_ts=None):
        calls.append(after_ts)
        return [] if after_ts else [(11824, "t", "2026-12-10")]
    monkeypatch.setattr(pd, "new_kb_docs", docs)
    monkeypatch.setattr(pd, "propose_changes", lambda *a: (_ for _ in ()).throw(AssertionError("no Sonnet call")))
    out = pd.refresh("新疆", "pg", "k", only_if_new=True)
    assert "已有草稿" in out and "无更晚资料" in out and calls[-1] == TODAY.isoformat()


def test_sunday_rebuilds_when_newer_docs_after_the_draft(monkeypatch):
    seen = _patch_refresh(monkeypatch, docs_since=[(11824, "t", "2026-12-10"), (11990, "u", "2026-12-14")],
                          changes=[{"qid": "Q1", "action": "add", "new_bullet": "y（《u》，入库 2026-12-14）"}])
    monkeypatch.setattr(pd, "_latest_draft_built", lambda prov: ("新疆-2026-12-12.md", TODAY))
    out = pd.refresh("新疆", "pg", "k", only_if_new=True)
    assert "已自动采纳" in out and [d[0] for d in seen["docs"]] == [11824, 11990]    # superset of the old draft


def test_draft_built_parse_and_adopt_strips_it():
    ts = "2026-12-12T14:03:11+08:00"
    assert pd._parse_draft_built(f"---\nupdated: 2026-12-12\ndraft_built: {ts}\n---\n# x") == datetime.fromisoformat(ts)
    assert pd._parse_draft_built("---\nupdated: 2026-12-12\n---\n") is None
    assert "draft_built" not in pd.strip_draft_meta(f"---\nupdated: 2026-12-12\ndraft_built: {ts}\n---\n# x")


def test_failed_auto_adoption_falls_back_to_a_draft_and_says_so(monkeypatch):
    monkeypatch.setattr(pd, "refresh", lambda *a, **k: "新疆：⚠️ 自动采纳失败，已存草稿 knowledge/provinces/_drafts/新疆-x.md（回复「采纳 新疆」生效）")
    monkeypatch.setattr(pd, "_last_checked", lambda prov: None)
    fs = Feishu()
    out = pd.trigger_from_news([_item(11824, "新疆", 9)], "pg", "k", fs, "ou_x")
    assert out["rebuilds"] == 1 and "自动采纳失败" in fs.sent[0][1] and "回复 采纳 新疆" in fs.sent[0][1]


def test_last_checked_prefers_live_kb_checked_then_newest_draft(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "---\nupdated: 2026-12-13\nkb_checked: 2026-12-13T19:00:41+08:00\n---\n")
    assert pd._last_checked("山东") == datetime.fromisoformat("2026-12-13T19:00:41+08:00")
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "---\nupdated: 2026-12-13\n---\n")
    monkeypatch.setattr(pd, "_latest_draft_built", lambda prov: ("山东-2026-12-14.md", TODAY))
    assert pd._last_checked("山东") == TODAY
