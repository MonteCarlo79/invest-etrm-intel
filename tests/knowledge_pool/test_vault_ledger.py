import pytest

from services.knowledge_pool import vault_ledger as vl


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def execute(self, sql, params=None):
        self.conn.calls.append((sql, params))
        s = " ".join(sql.split())
        if s.startswith("SELECT value FROM hermes_settings"):
            k = params[0]
            self._rows = [(self.conn.settings[k],)] if k in self.conn.settings else []
        elif s.startswith("INSERT INTO hermes_settings") and "RETURNING" in s:
            n = int(self.conn.settings.get("vault_write_failures") or 0) + 1
            self.conn.settings["vault_write_failures"] = str(n)
            self._rows = [(str(n),)]
        elif s.startswith("INSERT INTO hermes_settings"):
            self.conn.settings[params[0]] = params[1]
        elif s.startswith("SELECT doc_id FROM staging.vault_notes"):
            self._rows = [(d,) for d in params[0] if d in self.conn.noted]
        elif s.startswith("SELECT path, doc_id"):
            self._rows = self.conn.pending

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeConn:
    def __init__(self):
        self.calls, self.settings, self.noted, self.pending = [], {}, set(), []
        self.commits = self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class BrokenConn:
    rollbacks = 0

    def cursor(self):
        raise RuntimeError("db down")

    def commit(self):
        raise RuntimeError("db down")

    def rollback(self):
        raise RuntimeError("db down")


@pytest.fixture
def fake_conn():
    return FakeConn()


@pytest.fixture
def broken_conn():
    return BrokenConn()


def test_record_is_an_upsert_on_path(fake_conn):
    assert vl.record(fake_conn, "sources/a.md", 7, "news", "o", "s", "e1", "done") is True
    sql, params = fake_conn.calls[-1]
    assert "ON CONFLICT (path) DO UPDATE" in sql
    assert "written_at" not in sql.split("DO UPDATE")[1]  # first write time is kept
    assert params == ("sources/a.md", 7, "news", "o", "s", "e1", "done")
    assert fake_conn.commits == 1


def test_noted_doc_ids_empty_input_makes_no_query(fake_conn):
    assert vl.noted_doc_ids(fake_conn, []) == set()
    assert fake_conn.calls == []
    fake_conn.noted = {1, 2}
    assert vl.noted_doc_ids(fake_conn, [2, 3]) == {2}


def test_pending_summaries(fake_conn):
    fake_conn.pending = [("p.md", 5)]
    assert vl.pending_summaries(fake_conn, 10) == [{"path": "p.md", "doc_id": 5}]
    sql, params = fake_conn.calls[-1]
    assert "doc_id IS NOT NULL" in sql and "ORDER BY written_at" in sql
    assert params == (10,)


def test_bump_failure_increments_and_stores_error(fake_conn):
    assert vl.failure_state(fake_conn) == {"count": 0, "last_error": None}
    assert vl.bump_failure(fake_conn, "x" * 500) == 1
    assert vl.bump_failure(fake_conn, "boom") == 2
    assert vl.failure_state(fake_conn) == {"count": 2, "last_error": "boom"}
    vl.bump_failure(fake_conn, "y" * 500)
    assert len(fake_conn.settings["vault_write_last_error"]) == 300
    vl.clear_failures(fake_conn)
    assert vl.failure_state(fake_conn) == {"count": 0, "last_error": None}


def test_ddl_file_mirrors_constant():
    from pathlib import Path
    f = Path(vl.__file__).resolve().parents[2] / "db" / "ddl" / "staging" / "vault_notes.sql"
    assert " ".join(f.read_text().split()) == " ".join(vl.DDL.split())


def test_reads_end_the_transaction(fake_conn):
    for call in (lambda: vl.get_setting(fake_conn, "k"),
                 lambda: vl.noted_doc_ids(fake_conn, [1]),
                 lambda: vl.pending_summaries(fake_conn, 3),
                 lambda: vl.failure_state(fake_conn)):
        before = fake_conn.rollbacks
        call()
        assert fake_conn.rollbacks > before


def test_bump_failure_is_one_atomic_commit(fake_conn):
    vl.bump_failure(fake_conn, "e")
    assert fake_conn.commits == 1
    assert "RETURNING value" in fake_conn.calls[0][0]
    assert len(fake_conn.calls) == 2


def test_ensure_table_executes_ddl(fake_conn):
    vl.ensure_table(fake_conn)
    assert "staging.vault_notes" in fake_conn.calls[-1][0]
    assert fake_conn.commits == 1


def test_helpers_swallow_db_errors(broken_conn):
    assert vl.ensure_table(broken_conn) is None
    assert vl.record(broken_conn, "p", 1, "c", "o", "s", "e", "done") is False
    assert vl.noted_doc_ids(broken_conn, [1]) == set()
    assert vl.pending_summaries(broken_conn, 5) == []
    assert vl.get_setting(broken_conn, "k") is None
    assert vl.set_setting(broken_conn, "k", "v") is None
    assert vl.bump_failure(broken_conn, "e") == 0
    assert vl.clear_failures(broken_conn) is None
    assert vl.failure_state(broken_conn) == {"count": 0, "last_error": None}


def test_auth_markers_ignore_the_note_path():
    path = "sources/2026/12/2026-12-05-token-economics-12.md"
    url = ("https://graph.microsoft.com/v1.0/me/drive/root:/etrm/bess-platform/knowledge/"
           f"{path}:/content")
    assert not vl.is_auth_error(f"vault upload failed ({path}): HTTPError: 500 Server Error "
                                f"for url: {url} (query redacted)")
    assert not vl.is_auth_error(f"ledger record failed: {path}")
    assert vl.is_auth_error(f"vault upload failed ({path}): HTTPError: 401 Unauthorized")
    assert vl.is_auth_error("vault upload failed (doc 3): HTTPError: 400 Bad Request for url: "
                            "https://login.microsoftonline.com/consumers/oauth2/v2.0/token")


def test_no_alert_for_a_500_on_a_token_named_note(fake_conn):
    vl.bump_failure(fake_conn, "vault upload failed (sources/2026/12/2026-12-05-token-economics-12.md)"
                               ": HTTPError: 500 Internal Server Error")
    sent = []
    assert vl.maybe_alert_auth(fake_conn, sent.append) is False and sent == []
