"""储能交易小组 (lane 01): render-order senders, edits and recalls in the store, the feed's input lines
(OCR / missing image / recalled / edited / 机密), the note's sections, no-items vs scan-failed, open issues
carried across days, and the group kept out of the lane-05 pipeline. Synthetic messages."""
import json
from datetime import datetime

from services.feishu_groups import scan as sc
from services.feishu_groups import trading_scan as ts
from services.feishu_groups import trading_group_feed as tf


def fid(ts_: str, low: int) -> str:  # Feishu id: unix seconds in the top 32 bits
    return str((int(datetime.fromisoformat(ts_).timestamp()) << 32) + low)


A, B, C = fid("2026-12-18T09:20:00", 900), fid("2026-12-18T09:20:00", 100), fid("2026-12-18T09:31:00", 5)


def item(i, name="", text="", cls="message-item text-message", self_=False):
    return {"id": i, "name": name, "text": text, "cls": cls, "self": self_, "links": []}


def test_normalize_keeps_render_order_within_a_second_and_skips_system_items_for_senders():
    items = [item(A, "张三", "重报 09:20"), item(B, "", "第二条"),
             item(C, "", "张三撤回了一条消息", "message-item system-text"), item(fid("2026-12-18T09:32:00", 1), "", "第三条")]
    out = ts.normalize(items)
    assert [m["id"] for m in out[:2]] == [A, B]  # B's low bits are smaller but it rendered after A
    assert [m["sender"] for m in out] == ["张三", "张三", "", "张三"]
    assert out[2]["kind"] == "system" and out[2]["recall_notice"] is True


def test_merge_records_new_edited_and_recalled_messages():
    store = {}
    assert ts.merge(store, ts.normalize([item(A, "张三", "原文")])) == {"new": 1, "edited": 0, "recalled": 0}
    assert ts.merge(store, ts.normalize([item(A, "张三", "更正后")])) == {"new": 0, "edited": 1, "recalled": 0}
    assert store[A]["text"] == "更正后" and store[A]["edits"] == ["原文"]
    st = ts.merge(store, ts.normalize([item(A, "", "张三撤回了一条消息", "message-item system-text")]))
    assert st["recalled"] == 1 and store[A]["recalled"] is True and store[A]["text"] == "更正后"


def test_feed_lines_mark_ocr_missing_images_recalls_edits_and_confidential():
    day = [{"id": A, "time": "2026-12-18T09:20:00+08:00", "sender": "张三", "kind": "text", "text": "申报重报", "recalled": False, "edits": ["初稿"]},
           {"id": B, "time": "2026-12-18T09:20:00+08:00", "sender": "李四", "kind": "image", "text": "", "ocr_text": "出清 120 MW", "ocr_status": "ok", "recalled": False, "edits": []},
           {"id": C, "time": "2026-12-18T09:31:00+08:00", "sender": "李四", "kind": "image", "text": "", "ocr_status": "missing", "recalled": False, "edits": []},
           {"id": fid("2026-12-18T10:00:00", 1), "time": "2026-12-18T10:00:00+08:00", "sender": "王五", "kind": "text", "text": "撤回前的话", "recalled": True, "edits": []},
           {"id": fid("2026-12-18T10:05:00", 1), "time": "2026-12-18T10:05:00+08:00", "sender": "王五", "kind": "text", "text": "机密：报价 300", "recalled": False, "edits": []}]
    lines = tf.message_lines(day)
    assert f"[09:20 张三 #{A}] [已编辑] 申报重报" in lines
    assert f"[09:20 李四 #{B}] [图片 OCR] 出清 120 MW" in lines
    assert f"[09:31 李四 #{C}] [图片，未识别，待核]" in lines
    assert any("[已撤回]" in ln for ln in lines) and any("（机密内容，见原文）" in ln for ln in lines)


def test_note_has_the_four_sections_and_tells_no_items_from_scan_failure():
    item_ = {"title": "申报重报", "posted": "12-18 09:20", "run_day": "12-19", "scope": "某站", "stage": "申报",
             "evidence": "09:20、09:30–10:15、10:18 三次", "impact": "", "status": "报出成功；系统原因未查明", "next_step": "",
             "certainty": "已确认", "message_ids": [A], "sources": ["储能交易小组"]}
    out = {"problems": [item_], "highlights": [], "market_intel": [], "open_issues": [], "give_agent": []}
    note = tf.render_note("2026-12-18", out, n_msgs=30, scan_ok=True, closed=[])
    for h in ("## Problems", "## Highlights", "## Market intelligence", "## Open issues"):
        assert h in note
    assert "09:20、09:30–10:15、10:18" in note and A in note
    empty = {k: [] for k in out}
    assert "当日无新事项" in tf.render_note("2026-12-18", empty, n_msgs=4, scan_ok=True, closed=[])
    assert "扫描失败" in tf.render_note("2026-12-18", empty, n_msgs=0, scan_ok=False, closed=[])


def test_open_issues_carry_over_and_closed_ones_leave_the_list():
    prev = [{"key": "k1", "title": "武川账单转正", "status": "待核"}, {"key": "k2", "title": "巴盟限充", "status": "跟进中"}]
    today = [{"key": "k1", "title": "武川账单转正", "status": "已转正", "closed": True},
             {"key": "k2", "title": "巴盟限充", "status": "跟进中", "closed": False},
             {"key": "k3", "title": "新问题", "status": "新开", "closed": False}]
    keep, closed = tf.carry_issues(prev, today)
    assert [i["key"] for i in keep] == ["k2", "k3"] and [i["key"] for i in closed] == ["k1"]


def test_the_trading_group_stays_out_of_the_lane05_scan_list():
    assert "储能交易小组" in sc.TRADING_GROUPS and "储能交易小组" not in sc.GROUPS


def test_run_calls_the_trading_group_feed_at_21_and_keeps_it_out_of_the_lane05_summary(tmp_path, monkeypatch):
    from services.feishu_groups import run, summarize, trading_group_feed
    from services.wecom_nominations import run_daily
    seen = {"summarize": None, "feed": [], "files": []}

    class Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 18, 21, 0)

    monkeypatch.setattr(run, "STATE_DIR", tmp_path)
    monkeypatch.setattr(run, "datetime", Now)
    monkeypatch.setattr(run_daily, "wait_for_network", lambda: True)
    monkeypatch.setattr(run.sc, "scan", lambda backfill_steps=40: {"资管交易运维产品沟通群": [{"id": "1"}]})
    monkeypatch.setattr(run.sc, "load_state", lambda: {})
    monkeypatch.setattr(run.sc, "save_state", lambda st: None)
    monkeypatch.setattr(run, "fetch_docs", lambda msgs, st: [])
    monkeypatch.setattr(run, "group_files", lambda st, groups=None, inbox=None, opener=None: seen["files"].append(groups) or [])
    monkeypatch.setattr(summarize, "summarize", lambda msgs, diff, files, voice: seen.__setitem__("summarize", msgs) or {"summary_md": "", "drafts": []})
    monkeypatch.setattr(run, "kb_handoff", lambda: None)
    monkeypatch.setattr(trading_group_feed, "daily_run", lambda now: seen["feed"].append(now) or "feed")
    import services.feishu_groups.trading_feed as tfeed
    monkeypatch.setattr(tfeed, "trading_feed", lambda day=None: None)
    assert run.main() == 0
    assert seen["feed"] == [datetime(2026, 12, 18, 21, 0)]
    assert "储能交易小组" not in seen["summarize"] and [None, sc.TRADING_GROUPS] == seen["files"]


def _store(monkeypatch, tmp_path, msgs, runs):
    monkeypatch.setattr(sc, "STATE_DIR", tmp_path)
    d = ts.group_dir("储能交易小组")
    d.mkdir(parents=True)
    (d / "store.json").write_text(json.dumps({m["id"]: m for m in msgs}, ensure_ascii=False), encoding="utf-8")
    (d / "runs.jsonl").write_text("".join(json.dumps(r) + "\n" for r in runs), encoding="utf-8")
    monkeypatch.setattr(tf, "OUT_DIR", tmp_path / "feed")


def test_the_morning_run_redoes_yesterday_only_when_messages_came_after_its_note(tmp_path, monkeypatch):
    m1 = {"id": fid("2026-12-17T20:00:00", 1), "time": "2026-12-17T20:00:00+08:00", "sender": "张三", "kind": "text", "text": "a", "recalled": False, "edits": []}
    late = {"id": fid("2026-12-17T22:30:00", 1), "time": "2026-12-17T22:30:00+08:00", "sender": "张三", "kind": "text", "text": "b", "recalled": False, "edits": []}
    _store(monkeypatch, tmp_path, [m1], [{"time": "2026-12-17T21:00:00+08:00", "ok": True}])
    gen = lambda s, d, f: {"problems": [], "highlights": [], "market_intel": [], "open_issues": [], "give_agent": []}
    tf.daily_run(datetime(2026, 12, 17, 21, 0), gen)
    assert tf.daily_run(datetime(2026, 12, 18, 8, 30), gen) == "no feed this run"
    store = ts.load_store("储能交易小组"); store[late["id"]] = late; ts.save_store("储能交易小组", store)
    assert tf.daily_run(datetime(2026, 12, 18, 8, 30), gen).endswith("交易事项_20261217.md")


def test_a_day_with_only_failed_scans_says_so(tmp_path, monkeypatch):
    _store(monkeypatch, tmp_path, [], [{"time": "2026-12-18T08:30:00+08:00", "ok": False, "error": "offline"}])
    assert tf.scan_ok("2026-12-18") is False
    note = tf.feed("2026-12-18").read_text(encoding="utf-8")
    assert "扫描失败" in note and "当日无新事项" not in note
