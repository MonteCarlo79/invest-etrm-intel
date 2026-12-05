# tests/hermes/test_library_wiring.py
"""Library v1 Stage 1 — Hermes wiring (immediate source notes, default document
ingest, nightly librarian job, vault failure alerts, reader inbox rule).

No real Feishu / OneDrive / LLM / DB: everything external is faked.
"""
import json
from datetime import datetime, timezone

import pytest

from services.hermes.agent import HermesAgent
from services.hermes.models import Action


class _FakeTasks:
    def get_setting(self, key): return None
    def set_setting(self, key, value): pass


def _agent() -> HermesAgent:
    return HermesAgent(tasks=_FakeTasks(), anthropic_api_key="k")


# ── fake psycopg2 connection for the note helper ─────────────────────────────

_DOC_COLS = ["id", "title", "file_name", "category", "province", "region_province",
             "source_name", "published_at", "created_at"]


class _Cur:
    def __init__(self, row):
        self._row = row
        self.description = [(c,) for c in _DOC_COLS]
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        return self._row

    def close(self):
        pass


class _Conn:
    def __init__(self, row):
        self.cur = _Cur(row)
        self.rolled_back = 0
        self.closed = False

    def cursor(self):
        return self.cur

    def rollback(self):
        self.rolled_back += 1

    def commit(self):
        pass

    def close(self):
        self.closed = True


_ROW = (42, "新能源政策", "https://x/a", "policy", "山东", None, "sd.gov",
        None, datetime(2026, 12, 5, 2, 0, tzinfo=timezone.utc))


@pytest.fixture
def note_env(monkeypatch):
    """Fake DB + vault writer/ledger for agent._write_vault_note."""
    import psycopg2
    from services.knowledge_pool import vault_writer, vault_ledger

    monkeypatch.setenv("PGURL", "postgresql://fake")
    env = {"conn": _Conn(_ROW), "writes": [], "records": [], "bumps": [],
           "result": {"path": "sources/2026/12/2026-12-05-新能源政策-42.md", "etag": "e1"}}
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: env["conn"])

    def _write(doc, summary, channel=None, origin=None, sender=""):
        env["writes"].append(dict(doc=doc, summary=summary, channel=channel,
                                  origin=origin, sender=sender))
        if env["result"] is None:
            vault_writer.last_error = "HTTPError: 401 invalid_grant"
        return env["result"]

    monkeypatch.setattr(vault_writer, "write_source_note", _write)
    monkeypatch.setattr(vault_ledger, "record",
                        lambda conn, *a: env["records"].append(a) or True)
    monkeypatch.setattr(vault_ledger, "bump_failure",
                        lambda conn, err: env["bumps"].append(err) or 1)
    return env


# ── 1. URL path ──────────────────────────────────────────────────────────────

class _FakeKBConn:
    def __enter__(self): return self
    def __exit__(self, *a): return False

    def cursor(self):
        rows = [("正文", "新能源政策")]

        class C:
            def __enter__(s): return s
            def __exit__(s, *a): return False
            def execute(s, *a): pass
            def fetchall(s): return rows
        return C()


class _FakeLLM:
    class messages:
        @staticmethod
        def create(**kw):
            class R:
                content = [type("B", (), {"text": "核心观点：测试摘要"})()]
            return R()


def _patch_url_ingest(monkeypatch, is_new=True):
    from services.knowledge_pool import knowledge_docs
    import shared.anthropic_client as ac
    monkeypatch.setattr(knowledge_docs, "register_url",
                        lambda url, api_key: (42, is_new, "policy"))
    monkeypatch.setattr(knowledge_docs, "get_conn", lambda: _FakeKBConn())
    monkeypatch.setattr(ac, "make_client", lambda key: _FakeLLM())


def test_url_reply_includes_note_path_and_survives_note_failure(monkeypatch, note_env):
    _patch_url_ingest(monkeypatch)
    agent = _agent()
    reply = agent.execute(Action(action="INGEST_URL",
                                 params={"url": "https://x/a", "_sender": "ou_123"}))
    assert "核心观点：测试摘要" in reply
    assert reply.endswith("\n📒 笔记：sources/2026/12/2026-12-05-新能源政策-42.md")
    w = note_env["writes"][0]
    assert w["channel"] == "hermes_url" and w["origin"] == "https://x/a"
    assert w["sender"] == "ou_123" and w["summary"] == "核心观点：测试摘要"
    assert w["doc"]["id"] == 42 and w["doc"]["title"] == "新能源政策"
    rec = note_env["records"][0]
    assert rec[0] == "sources/2026/12/2026-12-05-新能源政策-42.md" and rec[-1] == "done"
    assert note_env["conn"].closed and note_env["conn"].rolled_back >= 1

    # note upload fails → same reply minus the note line; failure counted
    note_env["result"] = None
    reply2 = agent.execute(Action(action="INGEST_URL", params={"url": "https://x/a"}))
    assert "核心观点：测试摘要" in reply2 and "📒" not in reply2
    assert note_env["bumps"] == ["HTTPError: 401 invalid_grant"]

    # DB down → reply unchanged, no exception
    import psycopg2
    def _boom(*a, **k):
        raise psycopg2.OperationalError("down")
    monkeypatch.setattr(psycopg2, "connect", _boom)
    reply3 = agent.execute(Action(action="INGEST_URL", params={"url": "https://x/a"}))
    assert "核心观点：测试摘要" in reply3 and "📒" not in reply3


def test_url_already_in_kb_writes_no_note(monkeypatch, note_env):
    _patch_url_ingest(monkeypatch, is_new=False)
    reply = _agent().execute(Action(action="INGEST_URL", params={"url": "https://x/a"}))
    assert "📒" not in reply and note_env["writes"] == []


# ── 2. File path ─────────────────────────────────────────────────────────────

def _patch_file_ingest(monkeypatch, is_new=True):
    from services.knowledge_pool import knowledge_docs
    monkeypatch.setattr(knowledge_docs, "register_and_ingest",
                        lambda **kw: (42, is_new, "policy"))


def test_file_ingest_writes_pending_note_with_folder_origin(monkeypatch, note_env):
    _patch_file_ingest(monkeypatch)
    reply = _agent().ingest_file_to_kb("a.pdf", b"x", note_origin="OneDrive/etrm/data",
                                       sender="ou_9")
    assert reply.endswith("\n📒 笔记：sources/2026/12/2026-12-05-新能源政策-42.md")
    w = note_env["writes"][0]
    assert w["channel"] == "hermes_file" and w["origin"] == "OneDrive/etrm/data"
    assert w["summary"] is None and w["sender"] == "ou_9"
    assert note_env["records"][0][-1] == "pending"


def test_file_ingest_without_origin_writes_no_note(monkeypatch, note_env):
    """Non-interactive callers (record_fact, telegram) are left to the nightly librarian."""
    _patch_file_ingest(monkeypatch)
    reply = _agent().ingest_file_to_kb("a.pdf", b"x")
    assert "📒" not in reply and note_env["writes"] == []


# ── 3. Default KB ingest rule ────────────────────────────────────────────────

def test_document_extensions_default_to_kb_ingest_and_spreadsheets_do_not():
    from services.hermes.app import _should_auto_ingest
    for name in ("a.pdf", "b.DOCX", "c.doc", "d.pptx", "e.ppt", "f.txt", "g.md",
                 "h.png", "i.JPG", "j.jpeg", "k.webp"):
        assert _should_auto_ingest(name), name
    for name in ("a.xlsx", "b.xls", "c.CSV", "noext", "z.zip", "pdf"):
        assert not _should_auto_ingest(name), name


# ── 4. Reader inbox rule ─────────────────────────────────────────────────────

def test_reader_blocks_inbox_segment_but_not_inbox_in_a_title(monkeypatch):
    from services.knowledge_pool import vault_reader

    class _Client:
        def read_file_by_path(self, p):
            return b"note body"

    monkeypatch.setattr(vault_reader, "_client", lambda: _Client())
    assert vault_reader.read_note("sources/2026/12/2026-12-05-inbox-zero-7.md") == "note body"
    assert vault_reader.read_note("hermes/inbox/x.md") == ""
    assert vault_reader.read_note("inbox/x.md") == ""


# ── 5. Librarian job + auth alert ────────────────────────────────────────────

def test_vault_alert_needed_rule():
    from services.hermes.app import _vault_alert_needed
    assert _vault_alert_needed(0, {"count": 3, "last_error": "HTTPError: 400 invalid_grant"})
    assert _vault_alert_needed(0, {"count": 1, "last_error": "401 Unauthorized"})
    assert _vault_alert_needed(0, {"count": 1, "last_error": "Access TOKEN expired"})
    assert not _vault_alert_needed(3, {"count": 5, "last_error": "invalid_grant"})
    assert not _vault_alert_needed(0, {"count": 0, "last_error": "invalid_grant"})
    assert not _vault_alert_needed(0, {"count": 2, "last_error": "timeout talking to graph"})
    assert not _vault_alert_needed(0, {"count": 2, "last_error": None})


def test_auth_failure_alert_sent_once(monkeypatch):
    import psycopg2
    from services.hermes import app as happ
    from services.knowledge_pool import librarian, vault_ledger

    states = iter([
        {"count": 0, "last_error": None},                    # run 1 before
        {"count": 3, "last_error": "HTTPError 400: invalid_grant"},  # run 1 after
        {"count": 3, "last_error": "HTTPError 400: invalid_grant"},  # run 2 before
        {"count": 5, "last_error": "HTTPError 400: invalid_grant"},  # run 2 after
    ])
    settings = {}
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: _Conn(None))
    monkeypatch.setattr(vault_ledger, "failure_state", lambda conn: next(states))
    monkeypatch.setattr(vault_ledger, "set_setting",
                        lambda conn, k, v: settings.__setitem__(k, v))
    monkeypatch.setattr(librarian, "run", lambda pg, key: {"written": 0, "failed": 3})

    sent = []

    class _Feishu:
        def send_text(self, open_id, text):
            sent.append((open_id, text))

    happ._run_librarian_job("postgresql://fake", "k", _Feishu(), "ou_owner")
    happ._run_librarian_job("postgresql://fake", "k", _Feishu(), "ou_owner")
    assert sent == [("ou_owner",
                     "知识库写入失败（OneDrive 授权过期）— 运行 scripts/reauth_onedrive_hermes.py")]
    assert json.loads(settings["librarian_last_run"]) == {"written": 0, "failed": 3}


def test_librarian_job_never_raises(monkeypatch):
    import psycopg2
    from services.hermes import app as happ
    from services.knowledge_pool import librarian

    def _boom(*a, **k):
        raise psycopg2.OperationalError("down")
    monkeypatch.setattr(psycopg2, "connect", _boom)
    monkeypatch.setattr(librarian, "run", lambda pg, key: {"error": "x"})
    assert happ._run_librarian_job("postgresql://fake", "k", None, "") == {"error": "x"}


def test_librarian_job_registered_at_1840_utc():
    import inspect
    from services.hermes import app as happ
    src = inspect.getsource(happ.create_app)
    i = src.index('id="librarian_nightly"')
    block = src[src.rindex("scheduler.add_job(", 0, i):i]
    assert "_run_librarian_job" in block and "hour=18, minute=40" in block
    # inside the PG-gated block (registered before the data patrol, which is PG-gated)
    assert i < src.index("_run_patrol,")
