"""Province dossiers: default adoption + weekly memo of key changes (owner 2026-12-17, revised 2026-12-18).

Incremental updates go to one cumulative draft per province, listed in provinces/_采纳备忘/<YYYY-Www>.md (⚠️ numbers
to check first, then 修订 old → new, then 新增), and are accepted by default 3 days after the first pending change
unless the owner holds the draft (review_status: hold). The old version is archived on adoption.
"""
from datetime import datetime, timedelta, timezone

from services.hermes import province_dossier as pd

CST = timezone(timedelta(hours=8))
NOW = datetime(2026, 12, 17, 9, 30, tzinfo=CST)

OLD = """---
province: 山东
updated: 2026-12-08
---

# 山东 电力市场档案

## 数据快照

| 指标 | 数值 |
|---|---|
| a | 1 |

## Q2 火电小时数与容量补偿

- 容量补偿 165 元/kW·年（《A》，入库 2026-10-01）
- 知识库未覆盖

## Q7 储能价差与调频收益

- 二次调频池 7 亿（《B》，入库 2026-10-02）

## 现场情报（主人记录，未核实）

- 2026-12-10 [price] 听说调频要降 ⚠️未核实

## 相关

- 跨省主题：x
"""


def _updated(text, *changes):
    out, _ = pd.apply_changes(text, list(changes))
    return out


def test_change_summary_classifies_revise_add_and_ignores_gaps_snapshot_footer():
    new = _updated(OLD,
                   {"qid": "Q2", "action": "replace", "old_bullet": "容量补偿 165 元/kW·年（《A》，入库 2026-10-01）",
                    "new_bullet": "容量补偿 2027 年起 200 元/kW·年（《D》，入库 2026-12-15）"},
                   {"qid": "Q2", "action": "add", "new_bullet": "煤电利用小时 4200（《E》，入库 2026-12-15）"},
                   {"qid": "Q7", "action": "add", "new_bullet": "一次调频池 5.501 亿（《C》，入库 2026-12-15）" + pd.NUM_FLAG})
    new = new.replace("| a | 1 |", "| a | 2 |").replace("- 跨省主题：x", "- 跨省主题：y")
    items = pd.change_summary(OLD, new)
    kinds = [(i["section"].split()[0], i["kind"]) for i in items]
    assert kinds == [("Q2", "修订"), ("Q2", "新增"), ("Q7", "新增")]          # gap line, 数据快照, 相关 not reported
    assert items[0]["old"].startswith("容量补偿 165") and items[0]["new"].startswith("容量补偿 2027")
    assert [i["flagged"] for i in items] == [False, False, True]
    assert "🆕" not in items[1]["new"]


def test_change_summary_reports_a_vanished_line_as_deleted():
    items = pd.change_summary(OLD, OLD.replace("- 二次调频池 7 亿（《B》，入库 2026-10-02）\n", ""))
    assert [(i["kind"], i["old"][:6]) for i in items] == [("删除", "二次调频池 ")]


def test_memo_block_puts_numbers_to_check_first_then_revisions_then_additions():
    new = _updated(OLD,
                   {"qid": "Q7", "action": "add", "new_bullet": "一次调频池 5.501 亿（《C》）" + pd.NUM_FLAG},
                   {"qid": "Q2", "action": "replace", "old_bullet": "容量补偿 165 元/kW·年（《A》，入库 2026-10-01）",
                    "new_bullet": "容量补偿 200 元/kW·年（《D》）"},
                   {"qid": "Q2", "action": "add", "new_bullet": "煤电利用小时 4200（《E》）"})
    block = pd.memo_block("山东", NOW, "每周更新", pd.change_summary(OLD, new),
                          docs=[(11990, "山东容量电价新政", "2026-12-15")], archive="provinces/_archive/山东-2026-12-17-0930.md")
    assert block.startswith("## 山东 · 12-17 09:30 · 每周更新\n")
    assert "修订 1 · 新增 2 · ⚠️ 需核对 1 · 新资料 1 篇" in block
    assert "涉及：Q2 火电小时数与容量补偿（2） · Q7 储能价差与调频收益（1）" in block
    assert "旧版：[[provinces/_archive/山东-2026-12-17-0930]]" in block
    i_flag, i_rev, i_add = block.index("**⚠️ 需核对**"), block.index("**修订**"), block.index("**新增**")
    assert i_flag < i_rev < i_add
    assert "- Q2：~~容量补偿 165 元/kW·年（《A》，入库 2026-10-01）~~ → 容量补偿 200 元/kW·年（《D》）" in block
    assert block.count("一次调频池") == 1                                    # flagged item listed once, under ⚠️
    assert "资料：《山东容量电价新政》#11990" in block


def test_memo_path_is_the_iso_week_in_beijing_time():
    assert pd.memo_path(NOW) == "provinces/_采纳备忘/2026-W51.md"
    assert pd.memo_path(datetime(2026, 12, 20, 23, 30, tzinfo=CST)).endswith("2026-W51.md")      # Sunday
    assert pd.memo_path(datetime(2026, 12, 20, 16, 30, tzinfo=timezone.utc)).endswith("2026-W52.md")  # Mon 00:30 CST


class _Err(Exception):
    def __init__(self, status):
        super().__init__(str(status))
        self.response = type("R", (), {"status_code": status})()


class _Client:
    def __init__(self, memo=None, status=None):
        self.memo, self.status = memo, status

    def read_file_by_path(self, path):
        if self.status:
            raise _Err(self.status)
        return self.memo.encode("utf-8")


def _capture(monkeypatch, client):
    written = {}
    monkeypatch.setattr(pd, "_vault", lambda: (client, "root"))
    monkeypatch.setattr(pd, "write_note", lambda path, text: written.setdefault(path, text) or True)
    return written


def test_append_memo_creates_the_week_note_with_a_header(monkeypatch):
    written = _capture(monkeypatch, _Client(status=404))
    path = pd._append_memo("## 山东 · block\n", NOW, "山东")
    assert path == "provinces/_采纳备忘/2026-W51.md"
    assert written[path].startswith("---\nnote_type: dossier_adoption_memo\nweek: 2026-W51\n---")
    assert written[path].endswith("## 山东 · block\n")


def test_append_memo_keeps_earlier_entries(monkeypatch):
    written = _capture(monkeypatch, _Client(memo="# 头\n\n## 新疆 · earlier\n"))
    path = pd._append_memo("## 山东 · block\n", NOW, "山东")
    assert written[path] == "# 头\n\n## 新疆 · earlier\n\n## 山东 · block\n"


def test_unreadable_memo_is_never_overwritten(monkeypatch):
    written = _capture(monkeypatch, _Client(status=503))
    path = pd._append_memo("## 山东 · block\n", NOW, "山东")
    assert path == "provinces/_采纳备忘/2026-W51-1217-093000-山东.md"
    assert "provinces/_采纳备忘/2026-W51.md" not in written and written[path] == "## 山东 · block\n"


def test_go_live_archives_first_and_never_writes_live_when_the_archive_fails(monkeypatch):
    calls = []
    monkeypatch.setattr(pd, "write_note", lambda path, text: calls.append(path) or False)
    ok, archive, _ = pd._go_live("山东", OLD, OLD, NOW)
    assert not ok and archive == "provinces/_archive/山东-2026-12-17-0930.md" and calls == [archive]


def test_go_live_keeps_live_field_intel_and_stamps_kb_checked(monkeypatch):
    written = _capture(monkeypatch, _Client(status=404))
    draft = _updated(OLD.replace("- 2026-12-10 [price] 听说调频要降 ⚠️未核实\n", ""),
                     {"qid": "Q7", "action": "add", "new_bullet": "一次调频池 5 亿（《C》）"})
    built = datetime(2026, 12, 13, 19, 0, 41, tzinfo=CST)
    ok, archive, items = pd._go_live("山东", OLD, draft + "draft_built: x\n", NOW, kb_checked=built)
    live = written["provinces/山东.md"]
    assert ok and archive == "provinces/_archive/山东-2026-12-17-0930.md" and written[archive] == OLD
    assert "听说调频要降" in live                                  # owner's field intel survives adoption
    assert "kb_checked: 2026-12-13T19:00:41+08:00" in live and "draft_built" not in live and "🆕" not in live
    assert [i["kind"] for i in items] == ["新增"]


def test_new_kb_docs_uses_a_timestamp_window_after_kb_checked(monkeypatch):
    import psycopg2
    sqls = []

    class Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, args): sqls.append((sql, args))
        def fetchall(self): return []

    class Conn(Cur):
        def cursor(self): return Cur()

    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: Conn())
    pd.new_kb_docs("山东", "2026-12-13T19:00:41+08:00", "pg")
    pd.new_kb_docs("山东", "2026-12-08", "pg")
    assert "created_at > %s::timestamptz" in sqls[0][0] and "::date + 1" not in sqls[0][0]
    assert "created_at > %s::date + 1" in sqls[1][0]
    assert sqls[0][1][0] == "2026-12-13T19:00:41+08:00"


def test_adopt_draft_moves_drafts_and_logs_the_memo(monkeypatch):
    moved = []

    class C(_Client):
        def list_items(self, path):
            return [{"name": "山东-2026-12-13.md", "file": {}}, {"name": "山东-2026-12-14.md", "file": {}},
                    {"name": "_adopted", "folder": {}}]

        def move_item(self, path, dest):
            moved.append((path.rsplit("/", 1)[1], dest.rsplit("/", 1)[1]))

    draft = _updated(OLD, {"qid": "Q7", "action": "add", "new_bullet": "一次调频池 5 亿（《C》）"})
    draft = draft.replace("updated: 2026-12-08", "updated: 2026-12-14\ndraft_built: 2026-12-14T14:01:39+08:00")
    written = _capture(monkeypatch, C(status=404))
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": draft if path.endswith("12-14.md") else OLD)
    reply = pd.adopt_draft("山东", trigger="积压草稿 12-13、12-14")
    assert reply.startswith("✅ 已采纳 山东-2026-12-14.md") and "新增 1" in reply and "_采纳备忘/2026-W51.md" in reply
    assert moved == [("山东-2026-12-13.md", "_adopted"), ("山东-2026-12-14.md", "_adopted")]
    assert "kb_checked: 2026-12-14T14:01:39+08:00" in written["provinces/山东.md"]
    assert "积压草稿 12-13、12-14" in written["provinces/_采纳备忘/2026-W51.md"]


def test_adopt_draft_refuses_on_an_empty_live_read(monkeypatch):
    class C(_Client):
        def list_items(self, path):
            return [{"name": "山东-2026-12-14.md", "file": {}}]

    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "draft" if path else "")
    monkeypatch.setattr(pd, "write_note", lambda *a: (_ for _ in ()).throw(AssertionError("no write")))
    assert "档案未改动" in pd.adopt_draft("山东")


def test_adopt_at_is_three_days_later_at_the_20_00_run():
    assert pd._adopt_at(datetime(2026, 12, 20, 19, 5, tzinfo=CST)) == datetime(2026, 12, 23, 20, 0, tzinfo=CST)
    assert pd._adopt_at(datetime(2026, 12, 20, 20, 30, tzinfo=CST)) == datetime(2026, 12, 24, 20, 0, tzinfo=CST)


def test_strip_draft_meta_keeps_only_the_live_kb_mark():
    text = ("---\nupdated: 2026-12-20\npending_since: 2026-12-20T19:05:00+08:00\nreview_status: hold\n"
            "draft_kind: full\nkb_checked: 2026-12-20T19:05:00+08:00\ndraft_built: x\n---\n# 山东")
    out = pd.strip_draft_meta(text)
    assert "kb_checked: 2026-12-20T19:05:00+08:00" in out
    assert not any(k in out for k in ("pending_since", "review_status", "draft_kind", "draft_built"))


def _draft(since, extra=""):
    return f"---\nupdated: 2026-12-20\npending_since: {since}\n{extra}draft_built: {since}\n---\n# x\n"


def test_adopt_due_drafts_takes_due_drafts_skips_fresh_held_and_full(monkeypatch):
    drafts = {"山东-2026-12-20.md": _draft("2026-12-20T19:05:00+08:00"),
              "广西-2026-12-22.md": _draft("2026-12-22T14:00:00+08:00"),                      # not due yet
              "新疆-2026-12-20.md": _draft("2026-12-20T19:06:00+08:00", "review_status: hold\n"),
              "江苏-2026-12-19.md": _draft("2026-12-19T10:00:00+08:00", "draft_kind: full\n")}

    class C:
        def list_items(self, path):
            return [{"name": n, "file": {}} for n in drafts] + [{"name": "_adopted", "folder": {}}]

    adopted = []
    monkeypatch.setattr(pd, "_vault", lambda: (C(), "root"))
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": drafts[path.rsplit("/", 1)[1]])
    monkeypatch.setattr(pd, "adopt_draft", lambda prov, trigger: adopted.append((prov, trigger)) or f"✅ {prov}")
    out = pd.adopt_due_drafts(datetime(2026, 12, 23, 20, 0, tzinfo=CST))
    assert adopted == [("山东", "满 3 天自动采纳")]
    assert out == ["✅ 山东", "新疆：草稿 新疆-2026-12-20.md 已满 3 天，按 review_status: hold 暂缓"]
    assert pd.adopt_due_drafts(datetime(2026, 12, 25, 20, 0, tzinfo=CST))[-1].startswith("✅ 广西")  # hold: no repeat
