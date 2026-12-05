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
