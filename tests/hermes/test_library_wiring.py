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


def test_interactive_ledger_record_failure_is_counted_and_alerts(monkeypatch, note_env):
    from services.knowledge_pool import vault_ledger
    _patch_file_ingest(monkeypatch)
    monkeypatch.setattr(vault_ledger, "record", lambda conn, *a: False)
    alerts = []
    monkeypatch.setattr(vault_ledger, "maybe_alert_auth",
                        lambda conn, send: alerts.append(send) or False)
    agent = _agent()
    agent.vault_alert = "SEND"
    agent.ingest_file_to_kb("a.pdf", b"x", note_origin="OneDrive/etrm/data", sender="ou_9")
    assert note_env["bumps"] == ["ledger record failed: sources/2026/12/2026-12-05-新能源政策-42.md"]
    assert alerts == ["SEND"]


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


_DAILY_SPOT = "电力现货市场价格与运行日报（2026年12月4日）.pdf"
_MONTHLY_SPOT = "电力现货市场价格与运行月报（2026年10月）.pdf"
_EXCHANGE = "山东电力交易中心月报（2026年10月）.pdf"
_ROUTING = [  # (filename, ingested by the default branch?)
    (_DAILY_SPOT, False), (_MONTHLY_SPOT, False), (_EXCHANGE, False),
    ("负荷预测.xlsx", False), ("储能研究.pdf", True),
]


def test_default_kb_ingest_rule_excludes_routed_files():
    from services.hermes.app import _default_kb_ingest
    for name, expected in _ROUTING:
        assert _default_kb_ingest(name, "file") is expected, name


@pytest.mark.parametrize("filename,expected", _ROUTING)
def test_file_handler_default_branch_routing(monkeypatch, filename, expected):
    """Drive _handle_file_message end to end with every external call faked."""
    from services.hermes import app as happ

    def _stub(*a, **k):
        raise RuntimeError("stubbed ETL")
    for fn in ("ingest_pdf_bytes", "ingest_monthly_report", "_ingest_exchange_report",
               "upsert_capacity", "_capacity_from_file", "upsert_sysopfee",
               "_upsert_daili_file", "_capcomp_from_file", "classify_to_market_fundamentals"):
        monkeypatch.setattr(happ, fn, _stub)
    monkeypatch.setitem(happ._pending_folders, "ou_x", ("Hermes Uploads", 1))

    ingested = []

    class _OD:
        def upload_file(self, folder_path, filename, content):
            return {"name": filename, "webUrl": ""}

    class _Tasks:
        def get_file_rules(self):
            return []

    class _Agent:
        onedrive = _OD()
        tasks = _Tasks()

        def ingest_file_to_kb(self, filename, file_bytes, category="", note_origin="", sender=""):
            ingested.append((filename, note_origin, sender))
            return "ok"

    class _Feishu:
        def download_resource(self, *a):
            return b"%PDF-stub"

        def send_text(self, open_id, text):
            pass

        def send_card(self, open_id, card):
            pass

    happ._handle_file_message("ou_x", "mid_1", "fk", filename, "file", _Agent(), _Feishu())
    if expected:
        assert ingested == [(filename, "OneDrive/Hermes Uploads", "ou_x")]
    else:
        assert ingested == []


# ── 4. Reader: owner-only areas are path segments ────────────────────────────

def test_reader_refuses_owner_only_segments_not_words_in_a_title(monkeypatch):
    from services.knowledge_pool import vault_reader

    class _Client:
        def read_file_by_path(self, p):
            return b"note body"

    monkeypatch.setattr(vault_reader, "_client", lambda: _Client())
    assert vault_reader.read_note("认知/2026-12-05-inbox-zero.md") == "note body"
    assert vault_reader.read_note("spot_market/02_provinces/daily-sources.md") == "note body"
    for refused in ("hermes/inbox/x.md", "inbox/x.md",
                    "sources/2026/12/2026-12-05-a-7.md", "daily/2026-12-05-入库.md",
                    "认知/_drafts/2026-W49.md"):
        assert vault_reader.read_note(refused) == "", refused


# ── 5. Auth alert: once per outage, shared by the interactive path and the job ──

class _SettingsDB:
    """In-memory hermes_settings + doc row; real vault_ledger SQL runs against it."""

    def __init__(self):
        self.settings = {}

    def connect(self, *a, **k):
        return _SettingsConn(self)


class _SettingsCur:
    def __init__(self, db):
        self.db, self._rows, self.description = db, [], None

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        st = self.db.settings
        if s.startswith("SELECT id, title"):
            self.description = [(c,) for c in _DOC_COLS]
            self._rows = [_ROW]
        elif s.startswith("SELECT value FROM hermes_settings"):
            self._rows = [(st[params[0]],)] if params[0] in st else []
        elif s.startswith("INSERT INTO hermes_settings") and "RETURNING" in s:
            st["vault_write_failures"] = str(int(st.get("vault_write_failures") or 0) + 1)
            self._rows = [(st["vault_write_failures"],)]
        elif s.startswith("INSERT INTO hermes_settings"):
            st[params[0]] = params[1]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class _SettingsConn:
    def __init__(self, db):
        self.db = db

    def cursor(self):
        return _SettingsCur(self.db)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


_ALERT = "知识库写入失败（OneDrive 授权过期）— 运行 scripts/reauth_onedrive_hermes.py"


@pytest.fixture
def auth_env(monkeypatch):
    import psycopg2
    from services.knowledge_pool import librarian, vault_writer
    db = _SettingsDB()
    monkeypatch.setenv("PGURL", "postgresql://fake")
    monkeypatch.setattr(psycopg2, "connect", db.connect)

    def _fail(doc, summary, channel=None, origin=None, sender=""):
        vault_writer.last_error = "HTTPError 400: invalid_grant (refresh token expired)"
        return None
    monkeypatch.setattr(vault_writer, "write_source_note", _fail)

    def _run(pg, key):  # the nightly run hits the same dead token
        from services.knowledge_pool import vault_ledger
        vault_ledger.bump_failure(db.connect(), "HTTPError 400: invalid_grant")
        return {"written": 0, "failed": 1}
    monkeypatch.setattr(librarian, "run", _run)
    _patch_file_ingest(monkeypatch)

    sent = []

    class _Feishu:
        def send_text(self, open_id, text):
            sent.append((open_id, text))

    agent = _agent()
    from services.hermes import app as happ
    agent.vault_alert = happ._vault_alert_sender(_Feishu(), "ou_owner")
    return dict(db=db, sent=sent, agent=agent, feishu=_Feishu(), app=happ)


def test_auth_alert_once_interactive_then_nightly_then_rearmed(auth_env):
    from services.knowledge_pool import vault_ledger
    e = auth_env
    # (a) interactive failure first: count 0 -> 1 with invalid_grant -> exactly one alert
    reply = e["agent"].ingest_file_to_kb("a.pdf", b"x", note_origin="OneDrive/x", sender="ou_9")
    assert "📒" not in reply
    assert e["db"].settings["vault_write_failures"] == "1"
    assert e["sent"] == [("ou_owner", _ALERT)]
    # (b) nightly job afterwards (count 1 -> 2, still auth) -> no second alert
    stats = e["app"]._run_librarian_job("postgresql://fake", "k", e["feishu"], "ou_owner")
    assert stats == {"written": 0, "failed": 1}
    assert json.loads(e["db"].settings["librarian_last_run"]) == stats
    assert e["sent"] == [("ou_owner", _ALERT)]
    # a second interactive failure in the same outage -> still one alert
    e["agent"].ingest_file_to_kb("b.pdf", b"y", note_origin="OneDrive/x")
    assert len(e["sent"]) == 1
    # (c) re-auth clears failures (and the flag) -> the next auth failure alerts again
    vault_ledger.clear_failures(e["db"].connect())
    assert e["db"].settings["vault_auth_alerted"] == ""
    e["agent"].ingest_file_to_kb("c.pdf", b"z", note_origin="OneDrive/x")
    assert e["sent"] == [("ou_owner", _ALERT), ("ou_owner", _ALERT)]


def test_nightly_job_alerts_when_only_it_sees_the_auth_failure(auth_env):
    e = auth_env
    e["app"]._run_librarian_job("postgresql://fake", "k", e["feishu"], "ou_owner")
    e["app"]._run_librarian_job("postgresql://fake", "k", e["feishu"], "ou_owner")
    assert e["sent"] == [("ou_owner", _ALERT)]


def test_no_alert_for_non_auth_failures(auth_env):
    from services.knowledge_pool import vault_ledger
    conn = auth_env["db"].connect()
    vault_ledger.bump_failure(conn, "ReadTimeout talking to graph")
    assert vault_ledger.maybe_alert_auth(conn, lambda t: auth_env["sent"].append(t)) is False
    assert vault_ledger.maybe_alert_auth(conn, None) is False
    assert auth_env["sent"] == []


def test_librarian_job_never_raises(monkeypatch):
    import psycopg2
    from services.hermes import app as happ
    from services.knowledge_pool import librarian

    def _boom(*a, **k):
        raise psycopg2.OperationalError("down")
    monkeypatch.setattr(psycopg2, "connect", _boom)
    monkeypatch.setattr(librarian, "run", lambda pg, key: {"error": "x"})
    assert happ._run_librarian_job("postgresql://fake", "k", None, "") == {"error": "x"}


def test_librarian_job_is_usage_tagged_and_connects_with_timeout(monkeypatch):
    import psycopg2
    from services.hermes import app as happ
    from services.knowledge_pool import librarian
    from shared.usage_meter import current_caller
    kwargs = []

    def _connect(*a, **k):
        kwargs.append(k)
        raise psycopg2.OperationalError("down")
    monkeypatch.setattr(psycopg2, "connect", _connect)
    monkeypatch.setattr(librarian, "run", lambda pg, key: {"caller": current_caller()})
    assert happ._run_librarian_job("postgresql://fake", "k", None, "") == {"caller": "librarian"}
    assert kwargs == [{"connect_timeout": 5}]


def test_librarian_job_registered_at_1840_utc():
    import inspect
    from services.hermes import app as happ
    src = inspect.getsource(happ.create_app)
    i = src.index('id="librarian_nightly"')
    block = src[src.rindex("scheduler.add_job(", 0, i):i]
    assert "_run_librarian_job" in block and "hour=18, minute=40" in block
    # inside the PG-gated block (registered before the data patrol, which is PG-gated)
    assert i < src.index("_run_patrol,")
