# tests/hermes/test_library_stage2.py
"""Library v1 Stage 2, Task 2 — 记一下 without a province, rich text, merged forwards."""
import json
import threading
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from services.hermes.agent import HermesAgent
from services.hermes.models import Action


class _FakeTasks:
    def get_setting(self, key): return None
    def set_setting(self, key, value): pass


def _agent() -> HermesAgent:
    return HermesAgent(tasks=_FakeTasks(), anthropic_api_key="k")


@pytest.fixture
def rf_env(monkeypatch):
    """Fake extraction + every downstream writer of _record_fact."""
    import psycopg2
    from services.hermes import record_fact as rf
    from services.knowledge_pool import vault_writer, vault_ledger

    monkeypatch.setenv("PGURL", "postgresql://fake")
    env = {"fact": {"province": None, "fact_type": "other", "kb_title": "t"},
           "raise": None, "inbox": [], "drafts": [], "kb": [], "bumps": [],
           "inbox_result": "inbox/20261205-163600-x.md", "dossier": []}

    def _extract(text, client):
        if env["raise"]:
            raise env["raise"]
        return env["fact"]

    def _inbox(text, sender, channel, now=None):
        env["inbox"].append(dict(text=text, sender=sender, channel=channel))
        if env["inbox_result"] is None:
            vault_writer.last_error = "HTTPError: 401"
        return env["inbox_result"]

    class _C:
        def cursor(self): raise AssertionError("no DB use expected on the inbox path")
        def rollback(self): pass
        def close(self): pass

    monkeypatch.setattr(rf, "extract_fact", _extract)
    monkeypatch.setattr(rf, "write_fact_drafts",
                        lambda *a, **k: env["drafts"].append(1) or [])
    monkeypatch.setattr(vault_writer, "write_inbox_note", _inbox)
    monkeypatch.setattr(vault_ledger, "bump_failure",
                        lambda conn, err: env["bumps"].append(err) or 1)
    monkeypatch.setattr(vault_ledger, "maybe_alert_auth", lambda conn, alert: None)
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: _C())
    monkeypatch.setattr(
        "services.hermes.province_dossier.record_field_intel",
        lambda *a, **k: env["dossier"].append(a) or None)
    agent = _agent()
    monkeypatch.setattr(agent, "ingest_file_to_kb",
                        lambda *a, **k: env["kb"].append(a) or "kb ok")
    env["agent"] = agent
    return env


def test_inbox_note_path_and_frontmatter(monkeypatch):
    from services.knowledge_pool import vault_writer
    captured = {}
    monkeypatch.setattr(vault_writer, "_upload_item",
                        lambda area, fn, text, if_match=None:
                        captured.update(area=area, fn=fn, text=text) or {"path": f"{area}/{fn}", "etag": "e"})
    now = datetime(2026, 12, 5, 8, 36, tzinfo=timezone.utc)
    path = vault_writer.write_inbox_note("记一下：山东 今天价差拉大, 原因待查", "ou_1", "hermes_chat", now=now)
    assert path.startswith("inbox/20261205-163600-")
    assert path.endswith(".md")
    assert captured["area"] == "inbox"
    text = captured["text"]
    head = text.split("---")[1]
    keys = [l.split(":", 1)[0] for l in head.strip().splitlines()]
    assert keys == ["note_type", "sender", "channel", "created", "review_status"]
    assert "note_type: inbox" in head and "review_status: draft" in head
    assert "channel: hermes_chat" in head
    assert text.rstrip().endswith("记一下：山东 今天价差拉大, 原因待查")
    assert "记一下" not in captured["fn"]


def test_inbox_note_failure_returns_none_and_sets_error(monkeypatch):
    from services.knowledge_pool import vault_writer
    monkeypatch.setattr(vault_writer, "_client", lambda: None)
    assert vault_writer.write_inbox_note("x", "s", "c") is None
    assert vault_writer.last_error


def test_record_fact_without_province_goes_to_inbox(rf_env):
    reply = rf_env["agent"]._record_fact("记一下 某某消息", sender="ou_9")
    assert rf_env["inbox"] == [dict(text="记一下 某某消息", sender="ou_9", channel="hermes_chat")]
    assert not rf_env["drafts"] and not rf_env["kb"] and not rf_env["dossier"]
    assert "inbox/20261205-163600-x.md" in reply


def test_record_fact_empty_province_goes_to_inbox(rf_env):
    rf_env["fact"] = {"province": "", "fact_type": "other"}
    rf_env["agent"]._record_fact("记一下 a")
    assert len(rf_env["inbox"]) == 1 and not rf_env["drafts"]


def test_record_fact_extraction_error_goes_to_inbox(rf_env):
    rf_env["raise"] = RuntimeError("LLM down")
    reply = rf_env["agent"]._record_fact("记一下 重要事实")
    assert rf_env["inbox"][0]["text"] == "记一下 重要事实"
    assert "inbox/20261205-163600-x.md" in reply


def test_record_fact_inbox_failure_is_loud(rf_env):
    rf_env["inbox_result"] = None
    reply = rf_env["agent"]._record_fact("记一下 x")
    assert "未保存" in reply
    assert rf_env["bumps"] and "401" in rf_env["bumps"][0]


def test_record_fact_with_province_unchanged(rf_env):
    rf_env["fact"] = {"province": "山东", "fact_type": "price", "kb_title": "山东价"}
    reply = rf_env["agent"]._record_fact("记一下 山东 x")
    assert not rf_env["inbox"]
    assert rf_env["drafts"] == [1] and rf_env["kb"]
    assert "已记下" in reply


def test_dispatch_passes_sender(rf_env, monkeypatch):
    seen = {}
    agent = rf_env["agent"]
    monkeypatch.setattr(agent, "_record_fact",
                        lambda text, sender="": seen.update(text=text, sender=sender) or "ok")
    agent.execute(Action(action="RECORD_FACT", params={"text": "t", "_sender": "ou_7"}))
    assert seen == {"text": "t", "sender": "ou_7"}


# ── Feishu WS: post + merge_forward ──────────────────────────────────────────

def test_post_text_helper():
    from services.hermes.app import _post_text
    obj = {"title": "标题", "content": [
        [{"tag": "text", "text": "记一下 "}, {"tag": "a", "text": "链接", "href": "u"}],
        [{"tag": "at", "user_name": "张三"}, {"tag": "img", "image_key": "k"}, {"tag": "text", "text": "尾"}],
    ]}
    assert _post_text(obj) == "标题\n记一下 链接\n张三尾"
    assert _post_text({"content": [[{"tag": "text", "text": "a"}]]}) == "a"


@pytest.fixture
def ws_handle(monkeypatch):
    import sys
    import types
    from services.hermes import app as happ
    cap = {}

    class _Builder:
        def register_p2_im_message_receive_v1(self, fn):
            cap["handle"] = fn
            return self
        def build(self): return object()

    class _Cli:
        def __init__(self, *a, **k): pass
        def start(self): raise SystemExit

    # lark_oapi is not installed in the test venv — stub the pieces the WS thread touches.
    lark = types.ModuleType("lark_oapi")
    lark.EventDispatcherHandler = SimpleNamespace(builder=lambda *a: _Builder())
    lark.ws = SimpleNamespace(Client=_Cli)
    lark.LogLevel = SimpleNamespace(INFO=0)
    im = types.ModuleType("lark_oapi.api.im.v1")
    im.P2ImMessageReceiveV1 = object
    for name, mod in [("lark_oapi", lark), ("lark_oapi.api", types.ModuleType("lark_oapi.api")),
                      ("lark_oapi.api.im", types.ModuleType("lark_oapi.api.im")),
                      ("lark_oapi.api.im.v1", im)]:
        monkeypatch.setitem(sys.modules, name, mod)

    sent, handled = [], []

    class _Feishu:
        def send_text(self, open_id, text): sent.append((open_id, text))
        def add_reaction(self, *a): return None
        def delete_reaction(self, *a): pass

    class _Agent:
        tasks = SimpleNamespace(claim_message=lambda mid: True)

    monkeypatch.setattr(happ, "_handle_message",
                        lambda msg, *a, **k: handled.append(msg) or True)
    with pytest.raises(SystemExit):
        happ._feishu_ws_thread("id", "secret", _Agent(), _Feishu())
    return cap["handle"], sent, handled


def _event(mtype, content):
    return SimpleNamespace(event=SimpleNamespace(
        message=SimpleNamespace(message_id="m1", chat_id="c1", message_type=mtype,
                                content=json.dumps(content), create_time="1"),
        sender=SimpleNamespace(sender_id=SimpleNamespace(open_id="ou_a", user_id="uid"))))


def _wait(cond):
    for _ in range(100):
        if cond():
            return
        time.sleep(0.02)


def test_post_message_text_routed(ws_handle):
    handle, sent, handled = ws_handle
    handle(_event("post", {"title": "", "content": [[{"tag": "text", "text": "记一下 山东价格异常"}],
                                                     [{"tag": "text", "text": "第二行"}]]}))
    _wait(lambda: handled)
    assert handled[0].text == "记一下 山东价格异常\n第二行"
    assert handled[0].sender_id == "ou_a"


def test_merge_forward_asks_to_paste(ws_handle):
    handle, sent, handled = ws_handle
    handle(_event("merge_forward", {"content": "Merged and Forwarded Message"}))
    time.sleep(0.2)
    assert sent == [("ou_a", "合并转发的消息我暂时读不到，请把内容直接粘贴给我（可加「记一下」）。")]
    assert handled == []


# ── Task 5: library find, teach a rule, briefing digest line ───────────────

def test_library_find_formats_and_empty(monkeypatch):
    import psycopg2
    from datetime import date
    from services.knowledge_pool import library_find

    calls = {}

    class _Cur:
        def __init__(self, rows): self.rows = rows
        def execute(self, sql, params=None): calls.update(sql=sql, params=params)
        def fetchall(self): return self.rows
        def close(self): pass

    class _Conn:
        closed_flag = False
        def __init__(self, rows): self.rows = rows
        def cursor(self): return _Cur(self.rows)
        def rollback(self): pass
        def close(self): calls["closed"] = True

    rows = [("山东现货月报", "sd.pdf", "sources/a.md", "wechat", datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc))]
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: _Conn(rows))
    out = library_find.find("postgresql://x", "山东 月报", days=30)
    assert out == "• 山东现货月报 → sources/a.md（wechat，2026-12-03）"
    assert calls["sql"].count("ILIKE") >= 2 and "山东" not in calls["sql"]
    assert "%山东%" in calls["params"] and "%月报%" in calls["params"]
    assert calls["closed"]

    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: _Conn([]))
    assert library_find.find("postgresql://x", "山东", days=7) == "没有找到相关入库记录（近 7 天）。"
    assert library_find.find("postgresql://x", "  ", days=7) == "没有找到相关入库记录（近 7 天）。"


def test_router_library_find_dispatch(monkeypatch):
    from services.knowledge_pool import library_find
    monkeypatch.setenv("PGURL", "postgresql://fake")
    seen = {}
    monkeypatch.setattr(library_find, "find",
                        lambda pg, q, days=30, limit=10: seen.update(pg=pg, q=q, days=days) or "RESULT")
    a = _agent()
    assert a.execute(Action(action="LIBRARY_FIND", params={"query": "山东", "days": "9999"})) == "RESULT"
    assert seen["q"] == "山东" and seen["days"] == 365
    a.execute(Action(action="LIBRARY_FIND", params={"query": "山东", "days": "abc"}))
    assert seen["days"] == 30
    a.execute(Action(action="LIBRARY_FIND", params={"query": "山东", "days": 0}))
    assert seen["days"] == 1


def test_router_librarian_rule_dispatch(monkeypatch):
    from services.knowledge_pool import librarian_rules
    got = {}
    monkeypatch.setattr(librarian_rules, "append_proposed_rule",
                        lambda rule, today: got.update(rule=rule, today=today) or "knowledge/librarian/守则.md")
    a = _agent()
    out = a.execute(Action(action="LIBRARIAN_RULE", params={"rule": "以后山东月报归入 sources"}))
    assert out == "已记入守则（待确认）：knowledge/librarian/守则.md — 在 Obsidian 删除「待确认」标记即生效，或直接删掉这一行。"
    assert got["rule"] == "以后山东月报归入 sources"
    import re
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", got["today"])
    monkeypatch.setattr(librarian_rules, "append_proposed_rule", lambda rule, today: None)
    assert a.execute(Action(action="LIBRARIAN_RULE", params={"rule": "x"})) == "⚠️ 守则写入失败，请稍后再试。"


def test_router_prompt_lists_new_actions():
    from services.hermes.agent import SYSTEM_PROMPT
    assert SYSTEM_PROMPT.count("LIBRARY_FIND") >= 2
    assert SYSTEM_PROMPT.count("LIBRARIAN_RULE") >= 2


def _briefing_card(monkeypatch, setting):
    import psycopg2
    from services.hermes import scheduler
    from services.knowledge_pool import vault_ledger, vault_writer
    monkeypatch.setenv("PGURL", "postgresql://fake")

    class _C:
        def rollback(self): pass
        def close(self): pass

    if isinstance(setting, Exception):
        def _connect(*a, **k): raise setting
    else:
        def _connect(*a, **k): return _C()
    monkeypatch.setattr(psycopg2, "connect", _connect)
    monkeypatch.setattr(vault_ledger, "get_setting", lambda conn, key: setting)
    monkeypatch.setattr(scheduler, "_retry_list_open_cards", lambda t: [])
    monkeypatch.setattr(scheduler, "_get_shanghai_weather", lambda: "")
    monkeypatch.setattr(scheduler, "_get_shanghai_weekly_forecast", lambda: "")
    monkeypatch.setattr(vault_writer, "write_briefing_note", lambda *a, **k: None)
    sent = []
    feishu = SimpleNamespace(send_card=lambda open_id, card: sent.append(card),
                             send_text=lambda **k: None)
    scheduler.send_morning_briefing(None, feishu, "ou_1",
                                    now=datetime(2026, 12, 7, 8, 0, tzinfo=timezone.utc))
    return json.dumps(sent[0], ensure_ascii=False)


def test_briefing_has_digest_line(monkeypatch):
    s = json.dumps({"written": 12, "pending_summary": 3, "digest_path": "daily/2026-12-06-入库.md"})
    card = _briefing_card(monkeypatch, s)
    assert "📚 昨日入库 12 篇（待补摘要 3）→ knowledge/daily/2026-12-06-入库.md" in card


@pytest.mark.parametrize("setting", [None, "not json", RuntimeError("no db")])
def test_briefing_no_line_without_setting(monkeypatch, setting):
    assert "📚" not in _briefing_card(monkeypatch, setting)


# ── Final review I-1: 认知 merge notice to the owner after the nightly librarian run ──

def _librarian_job(monkeypatch, beliefs, feishu_raises=False):
    import psycopg2
    from services.hermes import app as happ
    from services.knowledge_pool import librarian

    def _down(*a, **k):
        raise psycopg2.OperationalError("down")
    monkeypatch.setattr(psycopg2, "connect", _down)
    monkeypatch.setattr(librarian, "run", lambda pg, key: {"written": 0, "beliefs": beliefs})
    sent = []

    class _Feishu:
        def send_text(self, open_id, text):
            if feishu_raises:
                raise RuntimeError("feishu down")
            sent.append((open_id, text))

    stats = happ._run_librarian_job("postgresql://fake", "k", _Feishu(), "ou_owner")
    assert stats["beliefs"] == beliefs
    return sent


def test_librarian_job_sends_belief_notice(monkeypatch):
    rejected = [f"2026-W49.md: 第{i}行: 无法解析" for i in range(12)]
    sent = _librarian_job(monkeypatch, {"merged": 3, "conflicts": 1, "rejected": rejected})
    (owner, text), = sent
    assert owner == "ou_owner"
    lines = text.split("\n")
    assert lines[0] == "🧠 认知合并：3 条已并入，1 页冲突待下次重试"
    assert lines[1] == "未合并（请在新草稿中重新勾选）："
    assert lines[2:] == rejected[:10]


def test_librarian_job_notice_without_rejections(monkeypatch):
    sent = _librarian_job(monkeypatch, {"merged": 2, "conflicts": 0, "rejected": []})
    assert sent == [("ou_owner", "🧠 认知合并：2 条已并入，0 页冲突待下次重试")]


@pytest.mark.parametrize("beliefs", [{"merged": 0, "conflicts": 0, "rejected": []}, None])
def test_librarian_job_no_notice_when_nothing_happened(monkeypatch, beliefs):
    assert _librarian_job(monkeypatch, beliefs) == []


def test_librarian_job_notice_send_failure_does_not_raise(monkeypatch):
    assert _librarian_job(monkeypatch, {"merged": 1, "conflicts": 0, "rejected": []},
                          feishu_raises=True) == []
