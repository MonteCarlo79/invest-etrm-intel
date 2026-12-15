"""Chat reader for 滨州储能对接群: id-timed messages, sender carry-forward, recall by id,
scroll to the newest message first. Synthetic items only."""
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from services.wecom_nominations import feishu_chat as fc
from services.wecom_nominations import feishu_fetch as ff

CST = ZoneInfo("Asia/Shanghai")
T0 = datetime(2026, 12, 5, 14, 44, 47, tzinfo=CST)
TEXT, FILE, SYSTEM = "message-item text-message", "message-item file-message", "message-item system-text"


def mid(ts: datetime) -> str:
    return str((int(ts.timestamp()) << 32) | 7)


def item(ts, name="", text="", cls=TEXT, self=False):
    return {"id": mid(ts), "self": self, "name": name, "text": text, "cls": cls}


def test_normalize_carries_sender_and_parses_file():
    a, b = fc.normalize([item(T0, "高婷婷", "储能转换效率94%"),
                         item(datetime(2026, 12, 5, 14, 48, 52, tzinfo=CST), "",
                              "日前充放电填充模板.xlsx\n10.6 KB", FILE)])
    assert set(a) == {"id", "time", "sender", "self", "kind", "text", "file_name", "file_size", "recall_notice"}
    assert (a["sender"], a["kind"], a["time"]) == ("高婷婷", "text", "2026-12-05T14:44:47+08:00")
    assert (b["sender"], b["kind"], b["file_name"], b["file_size"], b["time"]) == (
        "高婷婷", "file", "日前充放电填充模板.xlsx", "10.6 KB", "2026-12-05T14:48:52+08:00")


def test_system_items_do_not_take_or_break_sender():
    a, s, b = fc.normalize([item(T0, "李菲", "放电价格60"),
                            item(T0 + timedelta(minutes=1), "", "高婷婷 recalled a message.", SYSTEM),
                            item(T0 + timedelta(minutes=2), "", "充电价格-80")])
    assert (s["kind"], s["sender"], s["recall_notice"]) == ("system", "", True)
    assert (a["sender"], b["sender"], a["recall_notice"]) == ("李菲", "李菲", False)


def test_recall_marks_stored_message_only_by_same_id():
    x, y = fc.normalize([item(T0, "高婷婷", "申报价格3元"), item(T0 + timedelta(minutes=5), "李菲", "收到")])
    store = {}
    assert fc.merge(store, [x, y]) == {"new": 2, "recalled": 0, "edited": 0}
    y_before = dict(store[y["id"]])
    recall = fc.normalize([{"id": x["id"], "self": False, "name": "", "cls": SYSTEM,
                            "text": "高婷婷 recalled a message."}])[0]
    assert fc.merge(store, [recall]) == {"new": 0, "recalled": 1, "edited": 0}
    assert store[x["id"]]["recalled"] is True and store[x["id"]]["text"] == "申报价格3元"
    assert store[y["id"]] == y_before                       # absent from the scan: unchanged
    assert fc.merge(store, [recall]) == {"new": 0, "recalled": 0, "edited": 0}


def test_edit_keeps_history():
    store = {}
    x = fc.normalize([item(T0, "高婷婷", "放电价格60")])[0]
    fc.merge(store, [x])
    assert fc.merge(store, [dict(x, text="放电价格65")]) == {"new": 0, "recalled": 0, "edited": 1}
    assert store[x["id"]]["text"] == "放电价格65" and store[x["id"]]["edits"] == ["放电价格60"]


def test_merge_fills_a_missing_sender():
    store = {}
    x = fc.normalize([item(T0, "", "放电价格60")])[0]          # first read started mid-run
    fc.merge(store, [x])
    fc.merge(store, [dict(x, sender="高婷婷")])
    assert store[x["id"]]["sender"] == "高婷婷" and store[x["id"]]["edits"] == []


class FakeList:
    """A virtualised message list: `win` items rendered from `start`; wheel(dy) moves dy/100 items."""
    BASE = datetime(2026, 12, 3, 9, 0, tzinfo=CST)

    def __init__(self, n=60, start=20, win=10, names=None, stuck=0):
        self.items = [item(self.BASE + timedelta(minutes=10 * i), (names or {}).get(i, ""), f"m{i}")
                      for i in range(n)]
        self.start, self.win, self.wheels, self.stuck = start, win, [], stuck

    def evaluate(self):
        return [dict(x) for x in self.items[self.start:self.start + self.win]]

    def wheel(self, dy):
        """Scroll; returns (scrollTop, scrollHeight, clientHeight) like the page. The first `stuck`
        calls do not move (live 2026-12-15: the first read stalled mid-history)."""
        self.wheels.append(dy)
        if self.stuck:
            self.stuck -= 1
        else:
            self.start = max(0, min(len(self.items) - self.win, self.start + dy // 100))
        return 100 * self.start, 100 * len(self.items), 100 * self.win


def test_collect_scrolls_to_bottom_first():
    fl = FakeList(start=20, names={0: "高婷婷"})               # chat opens at the first unread message
    got = fc.collect(fl.evaluate, fl.wheel, stop_before=datetime(2026, 12, 1, tzinfo=CST))
    assert [x["text"] for x in got] == [f"m{i}" for i in range(60)]
    assert fl.wheels[0] > 0


def test_collect_stops_at_stop_before():
    fl = FakeList(start=50, names={0: "高婷婷", 25: "李菲", 45: "李菲"})
    got = fc.collect(fl.evaluate, fl.wheel, stop_before=FakeList.BASE + timedelta(minutes=10 * 30))
    idx = sorted(int(x["text"][1:]) for x in got)
    assert idx[-1] == 59 and 25 in idx                       # reached a named item older than stop_before
    assert idx[0] > 0                                        # and stopped there, not at the top


def test_collect_does_not_take_a_stall_for_the_end():
    fl = FakeList(start=20, names={0: "高婷婷"}, stuck=5)       # five scrolls that do not move
    got = fc.collect(fl.evaluate, fl.wheel, stop_before=datetime(2026, 12, 1, tzinfo=CST))
    assert [x["text"] for x in got] == [f"m{i}" for i in range(60)]


def test_collect_gives_up_on_a_list_that_never_moves():
    fl = FakeList(start=20, stuck=10 ** 6)
    got = fc.collect(fl.evaluate, fl.wheel, stop_before=datetime(2026, 12, 1, tzinfo=CST))
    assert len(got) == 10 and len(fl.wheels) == 2 * fc.STALL_STEPS


def test_stop_point_window_and_first_read():
    now = datetime(2026, 12, 15, 10, 0, tzinfo=CST)
    assert fc.stop_point({}, now, 72) < datetime(2026, 12, 1, tzinfo=CST)      # first read: whole history
    recent = {mid(now - timedelta(hours=5)): {}}
    assert fc.stop_point(recent, now, 72) == now - timedelta(hours=72)
    stale = {mid(now - timedelta(days=5)): {}}
    assert fc.stop_point(stale, now, 72) == now - timedelta(days=5)


def test_store_roundtrip_is_atomic(tmp_path):
    p = tmp_path / "chat.json"
    assert fc.load_store(p) == {}
    fc.save_store(p, {"1": {"text": "放电价格60"}})
    assert fc.load_store(p) == {"1": {"text": "放电价格60"}} and not list(tmp_path.glob("*.tmp"))


class _Page:
    """Enough of a page for _fetch_group with an empty Files tab."""
    url = "https://envision-energy.feishu.cn/next/messenger/"

    class _Loc:
        first = property(lambda self: self)

        def count(self):
            return 1

    def __init__(self):
        self.mouse = type("M", (), {"move": lambda *a: None, "wheel": lambda *a: None})()
        self.keyboard = type("K", (), {"press": lambda *a: None})()

    def get_by_text(self, *a, **k):
        return self._Loc()

    def inner_text(self, sel):
        return ""

    def screenshot(self, path):
        Path(path).write_bytes(b"")

    def content(self):
        return ""


def test_chat_failure_does_not_stop_the_files_tab(tmp_path, monkeypatch):
    monkeypatch.setattr(ff.time, "sleep", lambda s: None)
    monkeypatch.setattr(ff, "open_group", lambda pg, name, reload: None)
    monkeypatch.setattr(ff, "_files_panel", lambda pg: 100.0)
    listed = []
    monkeypatch.setattr(ff, "_panel_file_names", lambda pg, x: listed.append(x) or [])

    def boom(pg, path, window_h=72):
        raise RuntimeError("message list not found")

    monkeypatch.setattr(fc, "read_and_store", boom)
    cfg = ff.GroupConfig("滨州储能对接群", tmp_path, manifest=True, read_chat=True)
    stats = ff._fetch_group(_Page(), cfg, True, 5)
    assert "message list not found" in stats["chat"]["error"]
    assert listed and stats["downloaded"] == 0               # the Files tab still ran


def test_file_size_of_a_file_edited_in_feishu():
    """A file edited in Feishu after posting shows "Last updated …" glued to its size (live 2026-12-13)."""
    m = fc.normalize([item(T0, "李菲", "日前充放电填充模板.xlsx\n10.6 KBLast updated Dec 13, 11:38李菲", FILE)])[0]
    assert (m["file_name"], m["file_size"]) == ("日前充放电填充模板.xlsx", "10.6 KB")


def test_collect_walks_up_from_the_bottom_even_when_the_opening_view_covers_the_stop():
    """After a long absence the chat opens at the unread divider with an older named message in view;
    the downward jumps skip messages, so only a contiguous walk up from the bottom may stop the read."""
    fl = FakeList(start=20, names={22: "高婷婷"})
    got = fc.collect(fl.evaluate, fl.wheel, stop_before=FakeList.BASE + timedelta(minutes=10 * 25))
    assert set(range(26, 60)) <= {int(x["text"][1:]) for x in got}
