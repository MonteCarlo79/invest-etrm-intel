from services.hermes import province_dossier as pd

LIVE = """---
note_type: province_dossier
province: 山西
updated: 2026-12-04
---

# 山西 电力市场档案

## 数据快照

| 指标 | 数值 | 来源 |
|---|---|---|
| old | row | x |

## Q2 火电小时数与容量补偿

- 容量补偿 165 元/kW·年（《A》，入库 2026-10-01）
- 知识库未覆盖

## Q7 储能价差与调频收益

- 二次调频池 7 亿（《B》，入库 2026-10-02）

## 开放问题

1. q
"""


def test_apply_add_and_replace_keeps_everything_else():
    changes = [
        {"qid": "Q7", "action": "add", "new_bullet": "一次调频池 5 亿（《C》，入库 2026-12-05）"},
        {"qid": "Q2", "action": "replace", "old_bullet": "容量补偿 165 元/kW·年（《A》，入库 2026-10-01）",
         "new_bullet": "容量补偿 2027 年起调整为 200 元/kW·年（《D》，入库 2026-12-05）"},
    ]
    out, n = pd.apply_changes(LIVE, changes)
    assert n == 2
    assert "- 一次调频池 5 亿（《C》，入库 2026-12-05） 🆕" in out
    assert "- 容量补偿 2027 年起调整为 200 元/kW·年（《D》，入库 2026-12-05） 🆕" in out
    assert "165 元/kW·年" not in out
    assert out.index("一次调频池") > out.index("二次调频池") and out.index("一次调频池") < out.index("## 开放问题")
    assert "- 二次调频池 7 亿（《B》，入库 2026-10-02）" in out          # untouched line kept verbatim


def test_add_into_gap_section_replaces_gap_line():
    out, n = pd.apply_changes(LIVE, [{"qid": "Q2", "action": "add", "new_bullet": "煤电利用小时 4200（《E》，入库 2026-12-05）"}])
    q2 = out[out.index("## Q2"):out.index("## Q7")]
    assert n == 1 and "知识库未覆盖" not in q2 and "4200" in q2


def test_unknown_section_is_skipped():
    out, n = pd.apply_changes(LIVE, [{"qid": "Q99", "action": "add", "new_bullet": "y"}, {"qid": "", "new_bullet": "z"}])
    assert n == 0 and out == LIVE


def test_strip_new_markers():
    out, _ = pd.apply_changes(LIVE, [{"qid": "Q7", "action": "add", "new_bullet": "z（《C》）"}])
    assert " 🆕" not in pd.strip_new_markers(out) and "- z（《C》）" in pd.strip_new_markers(out)


def test_refresh_incremental_no_changes_writes_nothing(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg: [(1, "新文件", "2026-12-05")])
    monkeypatch.setattr(pd, "new_doc_excerpts", lambda ids, pg: "excerpt")
    monkeypatch.setattr(pd, "propose_changes", lambda *a: [])
    monkeypatch.setattr(pd, "write_note", lambda *a: (_ for _ in ()).throw(AssertionError("no write")))
    assert "未带来新事实" in pd.refresh("山西", "pg", "k", only_if_new=True)


class _Missing(Exception):
    response = type("R", (), {"status_code": 404})()


class _NoMemoYet:
    def read_file_by_path(self, path):
        raise _Missing("404")


def test_refresh_incremental_auto_adopts_with_archive_and_memo(monkeypatch):
    written = {}
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg: [(1, "新文件", "2026-12-05")])
    monkeypatch.setattr(pd, "new_doc_excerpts", lambda ids, pg: "excerpt")
    monkeypatch.setattr(pd, "propose_changes", lambda *a: [{"qid": "Q7", "action": "add", "new_bullet": "z（《C》）"}])
    monkeypatch.setattr(pd, "data_snapshot", lambda p, pg: "| 指标 | 数值 | 来源 |\n|---|---|---|\n| new | row | y |")
    monkeypatch.setattr(pd, "write_note", lambda path, text: written.setdefault(path, text) or True)
    monkeypatch.setattr(pd, "_vault", lambda: (_NoMemoYet(), "root"))
    out = pd.refresh("山西", "pg", "k", only_if_new=True)
    assert "已自动采纳 1 处更新" in out and "新增 1" in out
    live = written["provinces/山西.md"]
    assert "- z（《C》）" in live and "🆕" not in live and "| new | row | y |" in live and "| old | row | x |" not in live
    assert "updated: 2026-12-04" not in live and "kb_checked: " in live
    assert written[next(k for k in written if k.startswith("provinces/_archive/山西-"))] == LIVE
    assert not any(k.startswith("provinces/_drafts/") for k in written)
    memo = written[pd.memo_path()]
    assert memo.startswith("---\nnote_type: dossier_adoption_memo") and "## 山西 · " in memo and "每周更新" in memo
    assert "**新增**\n- Q7：z（《C》）" in memo and "旧版：[[provinces/_archive/山西-" in memo


def test_refresh_falls_back_to_draft_when_live_write_fails(monkeypatch):
    written = {}
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg: [(1, "新文件", "2026-12-05")])
    monkeypatch.setattr(pd, "new_doc_excerpts", lambda ids, pg: "excerpt")
    monkeypatch.setattr(pd, "propose_changes", lambda *a: [{"qid": "Q7", "action": "add", "new_bullet": "z（《C》）"}])
    monkeypatch.setattr(pd, "data_snapshot", lambda p, pg: "| a |")
    monkeypatch.setattr(pd, "write_note", lambda path, text: path.startswith("provinces/_drafts/") and bool(written.setdefault(path, text)))
    out = pd.refresh("山西", "pg", "k", only_if_new=True)
    assert "自动采纳失败" in out and "采纳 山西" in out
    draft = written[next(k for k in written if k.startswith("provinces/_drafts/山西-"))]
    assert "🆕" in draft and "draft_built: " in draft


def test_refresh_reads_kb_since_kb_checked(monkeypatch):
    seen = {}
    live = LIVE.replace("updated: 2026-12-04", "updated: 2026-12-13\nkb_checked: 2026-12-13T19:00:41+08:00")
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": live)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg: seen.setdefault("since", since) and [])
    assert "跳过" in pd.refresh("山西", "pg", "k", only_if_new=True)
    assert seen["since"] == "2026-12-13T19:00:41+08:00"


def test_normalise_changes_accepts_json_strings():
    raw = '[{"qid": "Q7", "action": "add", "new_bullet": "z（《C》）"}]'
    assert pd.normalise_changes(raw) == [{"qid": "Q7", "action": "add", "new_bullet": "z（《C》）"}]
    assert pd.normalise_changes(['{"qid": "Q2", "action": "add", "new_bullet": "y"}', "garbage", 3]) == \
        [{"qid": "Q2", "action": "add", "new_bullet": "y"}]
    assert pd.normalise_changes(None) == []


def test_weekly_mode_never_writes_live_when_read_fails(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": "")
    monkeypatch.setattr(pd, "build_dossier", lambda *a: (_ for _ in ()).throw(AssertionError("no rebuild")))
    monkeypatch.setattr(pd, "write_note", lambda *a: (_ for _ in ()).throw(AssertionError("no write")))
    assert "读取失败" in pd.refresh("贵州", "pg", "k", only_if_new=True)


def test_qid_with_label_and_unmatched_replace_falls_back_to_add():
    out, n = pd.apply_changes(LIVE, [
        {"qid": "Q7 储能价差与调频收益", "action": "add", "new_bullet": "a（《C》）"},
        {"qid": "Q2", "action": "replace", "old_bullet": "容量补偿是 165（措辞不同）", "new_bullet": "容量补偿 200（《D》）"},
    ])
    assert n == 2 and "- a（《C》） 🆕" in out and "- 容量补偿 200（《D》） 🆕" in out
    assert "165 元/kW·年" in out          # unmatched replace keeps the original line


def test_no_change_message_reports_proposed_count(monkeypatch):
    monkeypatch.setattr(pd, "read_dossier", lambda p, path="": LIVE)
    monkeypatch.setattr(pd, "new_kb_docs", lambda p, since, pg: [(1, "x", "2026-12-05")])
    monkeypatch.setattr(pd, "new_doc_excerpts", lambda ids, pg: "e")
    monkeypatch.setattr(pd, "propose_changes", lambda *a: [{"qid": "Q99", "action": "add", "new_bullet": "y"}])
    out = pd.refresh("山西", "pg", "k", only_if_new=True)
    assert "提议 1 条" in out and "应用 0 条" in out


def test_normalise_salvages_objects_from_truncated_json_string():
    raw = '[\n {"qid": "Q1", "action": "add", "new_bullet": "装机 12954 万千瓦（《A》，入库 2026-12-05）"},\n {"qid": "Q1", "action": "add", "new_bul'
    assert pd.normalise_changes(raw) == [{"qid": "Q1", "action": "add", "new_bullet": "装机 12954 万千瓦（《A》，入库 2026-12-05）"}]


def test_flag_unverified_numbers():
    src = "全社会用电量160.90亿千瓦时，同比增长5.01%；第一产业同比降低3.26%。"
    ok = {"qid": "Q1", "action": "add", "new_bullet": "用电量160.90亿千瓦时，同比增长5.01%（《A》，入库 2026-12-05）"}
    bad = {"qid": "Q1", "action": "add", "new_bullet": "用电量160.90亿千瓦时，同比增长5.501%（《A》，入库 2026-12-05）"}
    out = pd.flag_unverified_numbers([ok, bad], src)
    assert out[0]["new_bullet"] == ok["new_bullet"]
    assert out[1]["new_bullet"].endswith(pd.NUM_FLAG) and "5.501" in out[1]["new_bullet"]


def test_flag_ignores_watermark_split_digits():
    src = "（1）火电：结算电量 74.0 亿千瓦时，分摊市场结构平衡费用 225 源 6.有4 限 2 公 万元；电力用户 月32 0 1745 户"
    ok = {"qid": "Q1", "action": "add", "new_bullet": "火电分摊2256.42万元（《A》，入库 2026-12-05）"}
    # digit-bearing watermarks (「月30」 inside 21745) cannot be undone by joining → stay flagged for review
    ok2 = {"qid": "Q1", "action": "add", "new_bullet": "电力用户21745户（《A》，入库 2026-12-05）"}
    bad = {"qid": "Q1", "action": "add", "new_bullet": "火电结算电量74.5亿千瓦时（《A》，入库 2026-12-05）"}
    out = pd.flag_unverified_numbers([ok, ok2, bad], src)
    assert not out[0]["new_bullet"].endswith(pd.NUM_FLAG)
    assert out[1]["new_bullet"].endswith(pd.NUM_FLAG)
    assert out[2]["new_bullet"].endswith(pd.NUM_FLAG)
