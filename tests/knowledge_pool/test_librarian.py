"""Librarian run: source notes for new KB docs + daily 入库 digest (fake DB, fake uploads)."""
import random
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.knowledge_pool import librarian as lib
from services.knowledge_pool import librarian_rules as lr
from services.knowledge_pool import vault_writer as vw

UTC = timezone.utc
NOW = datetime(2026, 12, 5, 18, 40, tzinfo=UTC)  # 02:40 CST 12-06


# ── Fakes ────────────────────────────────────────────────────────────────────

class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def execute(self, sql, params=None):
        c = self.conn
        if c.broken:
            raise RuntimeError("db down")
        s = " ".join(sql.split())
        c.calls.append(s)
        for frag in c.fail_on:
            if frag in s:
                raise RuntimeError(f"injected failure on {frag}")
        if s == "SELECT NOW()":
            self._rows = [(c.clock + timedelta(seconds=1),)]  # the DB clock has moved on
        elif s.startswith("SELECT to_regclass"):
            self._rows = [("staging.vault_notes" if c.ledger_ready else None,)]
        elif s.startswith("SELECT d.id, d.file_name") or s.startswith("SELECT COUNT(*) FROM staging.spot_knowledge_docs"):
            assert "NOT EXISTS (SELECT 1 FROM staging.vault_notes v WHERE v.doc_id = d.id)" in s
            noted = {r["doc_id"] for r in c.ledger.values()}
            hits = sorted((d for d in c.docs if d["created_at"] > params[0]
                           and d.get("active") is not False and d["id"] not in noted),
                          key=lambda d: (d["created_at"], d["id"]))
            if s.startswith("SELECT COUNT"):
                self._rows = [(len(hits),)]
            else:
                self._rows = [tuple(d.get(k) for k in lib._DOC_COLS) for d in hits[: params[1]]]
        elif s.startswith("SELECT id, file_name"):
            ids = set(params[0])
            self._rows = [tuple(d.get(k) for k in lib._DOC_COLS) for d in c.docs if d["id"] in ids]
        elif s.startswith("SELECT summary_text FROM staging.kp_doc_summaries"):
            t = c.kp.get(params[0])
            self._rows = [(t,)] if t else []
        elif s.startswith("SELECT chunk_text FROM staging.spot_knowledge_chunks"):
            self._rows = [(t,) for t in c.chunks.get(params[0], [])[:8]]
        elif s.startswith("SELECT path, doc_id, channel"):
            self._rows = [(p, r["doc_id"], r["channel"], r["origin"], r["sender"], r["etag"])
                          for p, r in c.ledger.items() if p in params[0]]
        elif s.startswith("SELECT v.path, v.doc_id, d.title"):
            self._rows = [(p, r["doc_id"], d.get("title")) for p, r in sorted(c.ledger.items())
                          if r["doc_id"] is not None
                          for d in c.docs if d["id"] == r["doc_id"] and d.get("active") is False]
        elif s.startswith("SELECT v.path"):
            lo, hi = params
            out = []
            for p, r in sorted(c.ledger.items(), key=lambda kv: kv[1]["written_at"]):
                if r["doc_id"] is None or not (lo <= r["written_at"] < hi):
                    continue
                d = next((x for x in c.docs if x["id"] == r["doc_id"]), {})
                out.append((p, r["doc_id"], r["channel"], r["summary_state"], d.get("title"),
                            d.get("province") or d.get("region_province"), d.get("category"),
                            d.get("active")))
            self._rows = out
        # ledger (vault_ledger SQL)
        elif s.startswith("INSERT INTO staging.vault_notes"):
            path, doc_id, channel, origin, sender, etag, state = params
            first = c.ledger.get(path, {}).get("written_at", c.clock)  # kept on conflict
            c.ledger[path] = dict(doc_id=doc_id, channel=channel, origin=origin, sender=sender,
                                  etag=etag, summary_state=state, written_at=first)
            c.records += 1
        elif s.startswith("SELECT doc_id FROM staging.vault_notes"):
            noted = {r["doc_id"] for r in c.ledger.values()}
            self._rows = [(d,) for d in params[0] if d in noted]
        elif s.startswith("SELECT path, doc_id FROM staging.vault_notes"):
            rows = [(p, r["doc_id"]) for p, r in c.ledger.items()
                    if r["summary_state"] == "pending" and r["doc_id"] is not None]
            self._rows = rows[: params[0]]
        elif s.startswith("SELECT value FROM hermes_settings"):
            k = params[0]
            self._rows = [(c.settings[k],)] if k in c.settings else []
        elif s.startswith("INSERT INTO hermes_settings") and "RETURNING" in s:
            n = int(c.settings.get("vault_write_failures") or 0) + 1
            c.settings["vault_write_failures"] = str(n)
            self._rows = [(str(n),)]
        elif s.startswith("INSERT INTO hermes_settings"):
            c.settings[params[0]] = params[1]
        else:
            raise AssertionError(f"unexpected SQL: {s[:80]}")

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.docs, self.kp, self.chunks = [], {}, {}
        self.ledger, self.settings, self.calls = {}, {}, []
        self.clock = NOW
        self.ledger_ready = True
        self.broken = False
        self.records = 0
        self.closed = False
        self.fail_on = []  # SQL fragments that raise

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        self.closed = True


class FakeLLM:
    def __init__(self, text="核心观点：测试。关键数据：1 GW。"):
        self.calls = []
        self.messages = SimpleNamespace(create=self._create)
        self._text = text

    def _create(self, **kw):
        self.calls.append(kw)
        return SimpleNamespace(content=[SimpleNamespace(text=self._text)])


def _doc(i, created_at, **kw):
    d = dict(id=i, file_name=f"f{i}.pdf", category="policy", title=f"文档{i}",
             created_at=created_at, source_name=None, province="", region_province=None,
             published_at=None, ai_summary=None, active=True)
    d.update(kw)
    return d


@pytest.fixture
def env(monkeypatch):
    conn = FakeConn()
    notes, uploads = [], []

    def fake_write(doc, summary, channel=None, origin=None, sender=""):
        notes.append(dict(doc_id=doc["id"], summary=summary, channel=channel, origin=origin))
        if env.upload_ok:
            area, fn = vw.source_note_path(doc)
            return {"path": f"{area}/{fn}", "etag": f"e{doc['id']}"}
        return None

    def fake_upload(area, filename, text, if_match=None):
        uploads.append(dict(path=f"{area}/{filename}", text=text))
        return {"path": f"{area}/{filename}", "etag": "d1"} if env.upload_ok else None

    monkeypatch.setattr(vw, "write_source_note", fake_write)
    monkeypatch.setattr(vw, "_upload_item", fake_upload)
    monkeypatch.setattr(lib, "_connect", lambda pg_url: conn)
    monkeypatch.setattr(lib, "_existing_etag",
                        lambda path: (path in env.existing, env.existing.get(path)))
    monkeypatch.setattr(lr, "load_rules", lambda: env.rules)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("BEDROCK_REGION", raising=False)
    env = SimpleNamespace(conn=conn, notes=notes, uploads=uploads, upload_ok=True, existing={},
                          rules=lr.Rules(dict(lr.DEFAULTS), "", None))
    return env


class _HTTPError(Exception):
    def __init__(self, status):
        super().__init__(f"{status} error")
        self.response = SimpleNamespace(status_code=status)


def _run(env, client=None, now=NOW):
    return lib.run("postgresql://fake", "", now=now, client=client)


# ── Tests ────────────────────────────────────────────────────────────────────

def test_first_run_sets_start_and_ignores_older_docs(env):
    env.conn.docs = [_doc(1, NOW - timedelta(hours=30), ai_summary="旧"),
                     _doc(2, NOW - timedelta(hours=2), ai_summary="新")]
    out = _run(env)
    assert env.conn.settings[lib.START_KEY] == (NOW - timedelta(hours=24)).isoformat()
    assert out["written"] == 1 and out["overflow"] == 0
    assert [n["doc_id"] for n in env.notes] == [2]
    assert env.conn.closed


def test_summary_order_prefers_kp_summary_then_ai_summary_then_own(env):
    c = env.conn
    c.kp = {1: "KP摘要"}
    c.chunks = {1: ["x"], 2: ["y"], 3: ["正文一", "正文二"]}
    llm, budget = FakeLLM("OWN"), {"own": 5}
    assert lib.resolve_summary(c, _doc(1, NOW, ai_summary="AI摘要"), llm, budget) == "KP摘要"
    assert lib.resolve_summary(c, _doc(2, NOW, ai_summary="AI摘要"), llm, budget) == "AI摘要"
    assert lib.resolve_summary(c, _doc(3, NOW), llm, budget) == "OWN"
    assert budget["own"] == 4 and len(llm.calls) == 1
    call = llm.calls[0]
    assert call["model"] == "claude-haiku-4-5-20251001" and call["max_tokens"] == 300
    prompt = call["messages"][0]["content"]
    assert "120" in prompt and "核心观点" in prompt and "关键数据" in prompt and "正文二" in prompt


def test_doc_without_summary_or_chunks_gets_pending_note(env):
    env.conn.docs = [_doc(7, NOW - timedelta(hours=1), ingest_status="failed")]
    llm = FakeLLM()
    out = _run(env, client=llm)
    assert out["written"] == 1 and out["pending_summary"] == 1
    assert env.notes[0]["summary"] is None
    (row,) = env.conn.ledger.values()
    assert row["summary_state"] == "pending" and row["doc_id"] == 7
    assert llm.calls == []


def test_cap_300_oldest_first_and_overflow_reported(env):
    start = NOW - timedelta(days=7)
    env.conn.settings[lib.START_KEY] = start.isoformat()
    docs = [_doc(i, start + timedelta(minutes=i + 1), ai_summary="s") for i in range(1400)]
    random.Random(3).shuffle(docs)
    env.conn.docs = docs
    out = _run(env)
    assert out["written"] == 300 and out["overflow"] == 1100
    assert [n["doc_id"] for n in env.notes] == list(range(300))
    out2 = _run(env)  # the rest carries over
    assert out2["written"] == 300 and out2["overflow"] == 800
    assert [n["doc_id"] for n in env.notes[300:]] == list(range(300, 600))


def test_second_run_same_night_writes_nothing_new(env):
    env.conn.docs = [_doc(i, NOW - timedelta(hours=1, minutes=i), ai_summary="s") for i in range(3)]
    first = _run(env)
    second = _run(env)
    assert first["written"] == 3 and second["written"] == 0
    assert len(env.notes) == 3 and len(env.conn.ledger) == 3 and env.conn.records == 3
    digests = [u for u in env.uploads if u["path"].startswith("daily/")]
    assert len(digests) == 2 and digests[0]["path"] == digests[1]["path"] == "daily/2026-12-06-入库.md"
    assert all(digests[1]["text"].count(f"|文档{i}]]") == 1 for i in range(3))  # full list re-read
    assert second["digest_path"] == "daily/2026-12-06-入库.md"


def test_upload_failure_counts_and_skips_ledger_and_run_finishes(env):
    env.upload_ok = False
    env.conn.docs = [_doc(i, NOW - timedelta(hours=1, minutes=i), ai_summary="s") for i in range(4)]
    out = _run(env)
    assert out["failed"] == 4 and out["written"] == 0
    assert env.conn.records == 0 and env.conn.ledger == {}
    assert int(env.conn.settings["vault_write_failures"]) >= 4
    assert out["digest_path"] is None and "error" not in out


def test_success_clears_failure_counter(env):
    env.conn.settings["vault_write_failures"] = "5"
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    _run(env)
    assert env.conn.settings["vault_write_failures"] == "0"


def test_digest_groups_by_province_with_unclassified_last():
    written = [
        dict(path="sources/2026/12/a-1.md", title="甲", province="", category="news", channel="news"),
        dict(path="sources/2026/12/b-2.md", title="乙", province="山东", category="policy",
             channel="feishu_doc"),
        dict(path="sources/2026/12/c-3.md", title="丙", province="广东", category="policy",
             channel="news", active=False),
        dict(path="sources/2026/12/d-4.md", title="丁", province="山东", category="", channel="other",
             summary_state="pending"),
    ]
    text = lib.render_daily_digest("2026-12-06", written, overflow=12, failures=2,
                                   by_channel={"news": 2, "feishu_doc": 1, "other": 1})
    assert text.startswith("---\nnote_type: daily\ndate: 2026-12-06\ncreated: ")
    assert "## 概览" in text and "news: 2" in text and "12" in text and "失败" in text
    i_gd, i_sd, i_none = text.index("\n### 广东"), text.index("\n### 山东"), text.index("\n### 未分类")
    assert i_none > max(i_gd, i_sd)
    assert "[[sources/2026/12/b-2|乙]]" in text
    assert "来源已停用" in text.split("\n### 广东")[1].split("\n### ")[0]
    assert "#### policy" in text


def test_own_summary_budget_is_respected(env):
    env.conn.docs = [_doc(i, NOW - timedelta(hours=2) + timedelta(seconds=i)) for i in range(61)]
    env.conn.chunks = {i: ["正文"] for i in range(61)}
    llm = FakeLLM()
    out = _run(env, client=llm)
    assert len(llm.calls) == lib.MAX_OWN_SUMMARIES == 60
    assert out["written"] == 61 and out["pending_summary"] == 1
    assert env.notes[-1]["doc_id"] == 60 and env.notes[-1]["summary"] is None


def test_pending_notes_completed_before_new_docs_only_if_etag_current(env, monkeypatch):
    c = env.conn
    old = NOW - timedelta(days=2)
    c.settings[lib.START_KEY] = (NOW - timedelta(days=3)).isoformat()
    c.docs = [_doc(1, old), _doc(2, old), _doc(3, NOW - timedelta(hours=1))]
    c.chunks = {1: ["a"], 2: ["b"], 3: ["c"]}
    c.ledger = {
        "sources/x-1.md": dict(doc_id=1, channel="hermes_url", origin="http://u", sender="张三",
                               etag="E1", summary_state="pending", written_at=old),
        "sources/x-2.md": dict(doc_id=2, channel="news", origin="o", sender="",
                               etag="E2", summary_state="pending", written_at=old),
    }
    monkeypatch.setattr(lib, "_remote_etag", lambda path: {"sources/x-1.md": "E1"}.get(path, "EDITED"))
    llm = FakeLLM("补全摘要")
    c.clock = NOW + timedelta(hours=30)  # completion on a later day keeps the first written_at
    out = _run(env, client=llm, now=c.clock)
    completed = [u for u in env.uploads if u["path"] == "sources/x-1.md"]
    assert len(completed) == 1 and "补全摘要" in completed[0]["text"] and "张三" in completed[0]["text"]
    assert c.ledger["sources/x-1.md"]["summary_state"] == "done"
    assert c.ledger["sources/x-1.md"]["written_at"] == old
    assert not any(u["path"] == "sources/x-2.md" for u in env.uploads)  # owner edited: left alone
    assert out["completed"] == 1 and out["written"] == 1  # doc 3 is the only new doc


def test_missing_ledger_table_or_db_down_returns_error_without_writing(env):
    env.conn.ledger_ready = False
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    out = _run(env)
    assert "error" in out and env.notes == [] and out["written"] == 0
    env.conn.ledger_ready, env.conn.broken = True, True
    out = _run(env)
    assert "error" in out and env.notes == []


def test_summaries_from_kb_are_capped_at_a_sentence_end(env):
    c = env.conn
    long_kp = "第一句话说明背景。" * 40 + "尾巴"  # 362 chars
    c.kp = {1: long_kp * 2}
    s = lib.resolve_summary(c, _doc(1, NOW), None, {"own": 0})
    assert len(s) <= lib.SUMMARY_MAX_CHARS + 1 and s.endswith("。…")
    s2 = lib.resolve_summary(c, _doc(2, NOW, ai_summary="x" * 900), None, {"own": 0})
    assert s2 == "x" * lib.SUMMARY_MAX_CHARS + "…"
    assert lib.resolve_summary(c, _doc(3, NOW, ai_summary="短摘要"), None, {"own": 0}) == "短摘要"


def test_start_read_error_is_fatal_and_start_not_reset(env):
    env.conn.settings[lib.START_KEY] = (NOW - timedelta(days=3)).isoformat()
    env.conn.fail_on = ["SELECT value FROM hermes_settings"]
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    out = _run(env)
    assert "error" in out and env.notes == []
    assert env.conn.settings[lib.START_KEY] == (NOW - timedelta(days=3)).isoformat()


def test_selection_read_error_is_fatal_and_writes_nothing(env):
    env.conn.fail_on = ["NOT EXISTS"]
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    out = _run(env)
    assert "error" in out and env.notes == [] and out["written"] == 0


def test_ledger_record_failure_is_counted(env):
    env.conn.fail_on = ["INSERT INTO staging.vault_notes"]
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    out = _run(env)
    assert out["failed"] == 1 and out["written"] == 0
    assert "ledger record failed" in env.conn.settings["vault_write_last_error"]


def test_upload_exception_text_reaches_failure_state(monkeypatch):
    conn = FakeConn()
    conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]

    class Bad:
        def _get(self, *a, **k):  # the note does not exist yet
            raise _HTTPError(404)

        def list_items(self, *a, **k):  # no 认知 drafts/pages yet
            raise _HTTPError(404)

        def upload_file(self, *a, **k):
            raise Exception("invalid_grant: token expired")
    monkeypatch.setattr(vw, "_client", lambda: Bad())
    monkeypatch.setattr(lib, "_connect", lambda pg_url: conn)
    out = lib.run("postgresql://fake", "", now=NOW)
    assert out["failed"] == 1
    assert "invalid_grant" in conn.settings["vault_write_last_error"]


def test_etag_read_failure_is_counted(env, monkeypatch):
    c = env.conn
    old = NOW - timedelta(days=2)
    c.settings[lib.START_KEY] = (NOW - timedelta(days=3)).isoformat()
    c.docs = [_doc(1, old, ai_summary="s")]
    c.ledger = {"sources/x-1.md": dict(doc_id=1, channel="news", origin="o", sender="",
                                       etag="E1", summary_state="pending", written_at=old)}

    def boom(path):
        raise RuntimeError("401 Unauthorized")
    monkeypatch.setattr(lib, "_remote_etag", boom)
    out = _run(env)
    assert out["failed"] == 1 and c.ledger["sources/x-1.md"]["summary_state"] == "pending"
    assert "401" in c.settings["vault_write_last_error"]


# ── Final fix wave ───────────────────────────────────────────────────────────

def _ledger_row(doc_id, written_at, channel="news", state="done", etag="E"):
    return dict(doc_id=doc_id, channel=channel, origin="o", sender="", etag=etag,
                summary_state=state, written_at=written_at)


def test_digest_covers_rows_since_the_previous_run(env):
    """I-1: an interactive note written 10:00 CST yesterday lands in this morning's digest."""
    c = env.conn
    prev_run = NOW - timedelta(hours=24)                     # 02:40 CST 12-05
    c.settings[lib.START_KEY] = prev_run.isoformat()
    c.settings[lib.DIGEST_KEY] = prev_run.isoformat()
    c.settings[lib.DIGEST_FROM_KEY] = (prev_run - timedelta(hours=24)).isoformat()
    c.docs = [_doc(1, prev_run - timedelta(hours=2)), _doc(2, prev_run + timedelta(hours=7))]
    c.ledger = {
        "sources/2026/12/old-1.md": _ledger_row(1, datetime(2026, 12, 4, 17, 0, tzinfo=UTC)),  # 01:00 CST
        "sources/2026/12/new-2.md": _ledger_row(2, datetime(2026, 12, 5, 2, 0, tzinfo=UTC),    # 10:00 CST
                                                channel="hermes_url"),
    }
    out = _run(env)
    (digest,) = [u for u in env.uploads if u["path"].startswith("daily/")]
    assert digest["path"] == "daily/2026-12-06-入库.md" == out["digest_path"]
    assert "|文档2]] · hermes_url" in digest["text"] and "文档1" not in digest["text"]
    assert c.settings[lib.DIGEST_FROM_KEY] == prev_run.isoformat()
    assert c.settings[lib.DIGEST_KEY] == (NOW + timedelta(seconds=1)).isoformat()


def test_digest_first_run_uses_last_24h(env):
    c = env.conn
    c.settings[lib.START_KEY] = NOW.isoformat()
    c.docs = [_doc(1, NOW - timedelta(hours=30)), _doc(2, NOW - timedelta(hours=3))]
    c.ledger = {"sources/a-1.md": _ledger_row(1, NOW - timedelta(hours=30)),
                "sources/b-2.md": _ledger_row(2, NOW - timedelta(hours=3))}
    _run(env)
    (digest,) = [u for u in env.uploads if u["path"].startswith("daily/")]
    assert "文档2" in digest["text"] and "文档1" not in digest["text"]
    assert c.settings[lib.DIGEST_FROM_KEY] == (NOW - timedelta(hours=24)).isoformat()


def test_failed_digest_upload_keeps_the_window(env):
    env.upload_ok = False
    env.conn.settings[lib.START_KEY] = NOW.isoformat()
    _run(env)
    assert lib.DIGEST_KEY not in env.conn.settings


def test_stuck_pending_rows_do_not_block_completable_ones(env, monkeypatch):
    """I-2: 61 stuck rows (missing/inactive doc, nothing to summarise) + 1 completable row."""
    c = env.conn
    old = NOW - timedelta(days=2)
    c.settings[lib.START_KEY] = NOW.isoformat()
    for i in range(61):
        kind = i % 3   # 0: doc row missing, 1: doc inactive, 2: no kp/ai_summary/chunks
        if kind == 1:
            c.docs.append(_doc(i, old, active=False))
        elif kind == 2:
            c.docs.append(_doc(i, old))
        c.ledger[f"sources/s-{i}.md"] = _ledger_row(i, old + timedelta(seconds=i), state="pending")
    c.docs.append(_doc(100, old, ai_summary="可补全"))
    c.ledger["sources/ok-100.md"] = _ledger_row(100, old + timedelta(minutes=5), state="pending")
    monkeypatch.setattr(lib, "_remote_etag", lambda path: "E")
    out = _run(env, client=FakeLLM())
    assert out["completed"] == 1
    assert [u["path"] for u in env.uploads if u["path"].startswith("sources/")] == ["sources/ok-100.md"]
    assert all(r["summary_state"] == "done" for r in c.ledger.values())


def test_pending_row_waiting_for_own_summary_budget_stays_pending(env, monkeypatch):
    c = env.conn
    old = NOW - timedelta(days=2)
    c.settings[lib.START_KEY] = NOW.isoformat()
    c.docs = [_doc(1, old)]
    c.chunks = {1: ["正文"]}
    c.ledger = {"sources/p-1.md": _ledger_row(1, old, state="pending")}
    monkeypatch.setattr(lib, "_remote_etag", lambda path: "E")
    out = _run(env, client=None)  # no LLM: the own summary has to wait
    assert out["completed"] == 0 and c.ledger["sources/p-1.md"]["summary_state"] == "pending"


def test_pending_row_whose_own_summary_errors_stays_pending(env, monkeypatch):
    """A transient Haiku failure must not permanently close the row."""
    class BrokenLLM(FakeLLM):
        def _create(self, **kw):
            raise RuntimeError("overloaded")
    c = env.conn
    old = NOW - timedelta(days=2)
    c.settings[lib.START_KEY] = NOW.isoformat()
    c.docs = [_doc(1, old)]
    c.chunks = {1: ["正文"]}
    c.ledger = {"sources/p-1.md": _ledger_row(1, old, state="pending")}
    monkeypatch.setattr(lib, "_remote_etag", lambda path: "E")
    out = _run(env, client=BrokenLLM())
    assert out["completed"] == 0 and c.ledger["sources/p-1.md"]["summary_state"] == "pending"


def test_existing_note_is_not_overwritten_and_ledgered_done(env):
    """I-3: the target path already exists in OneDrive -> no upload, ledger row with its eTag."""
    c = env.conn
    c.docs = [_doc(5, NOW - timedelta(hours=1), ai_summary="s"),
              _doc(6, NOW - timedelta(hours=1), ai_summary="s")]
    area, fn = vw.source_note_path(c.docs[0])
    env.existing = {f"{area}/{fn}": "OWNER-ETAG"}
    out = _run(env)
    assert [n["doc_id"] for n in env.notes] == [6]
    row = c.ledger[f"{area}/{fn}"]
    assert row["etag"] == "OWNER-ETAG" and row["summary_state"] == "done" and row["doc_id"] == 5
    assert out["existing"] == 1 and out["written"] == 1


def test_existing_etag_via_graph(monkeypatch):
    calls = []

    class G:
        def __init__(self, result):
            self.result = result

        def _get(self, url, params=None):
            calls.append(url)
            if isinstance(self.result, Exception):
                raise self.result
            return self.result
    monkeypatch.setattr(vw, "_client", lambda: G({"eTag": "X"}))
    assert lib._existing_etag("sources/2026/12/a-1.md") == (True, "X")
    assert calls[-1].endswith("/me/drive/root:/etrm/bess-platform/knowledge/sources/2026/12/a-1.md")
    monkeypatch.setattr(vw, "_client", lambda: G(_HTTPError(404)))
    assert lib._existing_etag("sources/2026/12/a-1.md") == (False, None)
    monkeypatch.setattr(vw, "_client", lambda: G(_HTTPError(500)))
    with pytest.raises(_HTTPError):
        lib._existing_etag("sources/2026/12/a-1.md")


def test_existence_check_failure_is_counted_and_nothing_uploaded(env, monkeypatch):
    def boom(path):
        raise _HTTPError(401)
    monkeypatch.setattr(lib, "_existing_etag", boom)
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s")]
    out = _run(env)
    assert out["failed"] == 1 and env.notes == [] and env.conn.ledger == {}
    assert "existence check failed" in env.conn.settings["vault_write_last_error"]


def test_llm_client_gated_on_is_llm_available(env, monkeypatch):
    """M-1: Bedrock-only deployments (no api key) still get own summaries."""
    import shared.anthropic_client as ac
    llm = FakeLLM()
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1))]
    env.conn.chunks = {1: ["正文"]}
    monkeypatch.setattr(ac, "make_client", lambda key: llm)
    monkeypatch.setattr(ac, "is_llm_available", lambda key=None: True)
    out = _run(env)  # api_key ""
    assert len(llm.calls) == 1 and out["pending_summary"] == 0
    monkeypatch.setattr(ac, "is_llm_available", lambda key=None: False)
    monkeypatch.setattr(ac, "make_client", lambda key: pytest.fail("client without LLM config"))
    env.conn.docs.append(_doc(2, NOW - timedelta(minutes=30)))
    env.conn.chunks[2] = ["正文"]
    assert _run(env)["pending_summary"] == 1


def test_librarian_uses_rules_caps(env):
    env.rules = lr.Rules({**lr.DEFAULTS, "max_notes": 2}, "", "e")
    env.conn.docs = [_doc(i, NOW - timedelta(hours=1, minutes=i), ai_summary="s") for i in range(5)]
    out = _run(env)
    assert out["written"] == 2 and out["overflow"] == 3


def test_summary_prompt_includes_rules_body(env):
    env.rules = lr.Rules(dict(lr.DEFAULTS), "## 关注重点\n- 蒙西容量补偿", "e")
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1))]
    env.conn.chunks = {1: ["正文"]}
    llm = FakeLLM()
    _run(env, client=llm)
    prompt = llm.calls[0]["messages"][0]["content"]
    assert "## 主人的整理守则" in prompt and "蒙西容量补偿" in prompt and "正文" in prompt


def test_digest_lists_deactivated_once(env):
    env.conn.docs = [_doc(1, NOW - timedelta(hours=1), ai_summary="s", title="停用文档")]
    _run(env)
    env.conn.docs[0]["active"] = False
    out = _run(env)
    text = [u for u in env.uploads if u["path"] == out["digest_path"]][-1]["text"]
    assert text.count("## 来源已停用") == 1 and "停用文档" in text.split("## 来源已停用")[1]
    assert env.conn.settings[lib.INACTIVE_KEY] == "[1]"
    _run(env, now=NOW + timedelta(days=1))
    text = [u for u in env.uploads if u["path"].startswith("daily/")][-1]["text"]
    assert "## 来源已停用" not in text


def test_librarian_run_calls_merge(env, monkeypatch):
    from services.knowledge_pool import beliefs as bl
    calls = []
    monkeypatch.setattr(bl, "merge_reviewed",
                        lambda conn: calls.append(conn) or {"drafts": 1, "merged": 2, "errors": ["x"]})
    out = _run(env)
    assert calls == [env.conn]
    assert out["beliefs"]["merged"] == 2 and out["failed"] == 1
    assert env.conn.settings["vault_write_failures"] == "1"


def test_librarian_run_sync_error_bumps_failure_counter(env, monkeypatch):
    from services.knowledge_pool import beliefs as bl
    monkeypatch.setattr(bl, "merge_reviewed", lambda conn: {
        "drafts": 0, "merged": 0, "errors": [], "sync": {"deactivated": 0, "error": "认知目录读取失败: boom"}})
    out = _run(env)
    assert out["failed"] == 0  # count=False: not a per-note failure
    assert env.conn.settings["vault_write_failures"] == "1"
