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
    vl.record(fake_conn, "sources/a.md", 7, "news", "o", "s", "e1", "done")
    sql, params = fake_conn.calls[-1]
    assert "ON CONFLICT (path) DO UPDATE" in sql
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


def test_ensure_table_executes_ddl(fake_conn):
    vl.ensure_table(fake_conn)
    assert "staging.vault_notes" in fake_conn.calls[-1][0]
    assert fake_conn.commits == 1


def test_helpers_swallow_db_errors(broken_conn):
    assert vl.ensure_table(broken_conn) is None
    assert vl.record(broken_conn, "p", 1, "c", "o", "s", "e", "done") is None
    assert vl.noted_doc_ids(broken_conn, [1]) == set()
    assert vl.pending_summaries(broken_conn, 5) == []
    assert vl.get_setting(broken_conn, "k") is None
    assert vl.set_setting(broken_conn, "k", "v") is None
    assert vl.bump_failure(broken_conn, "e") == 0
    assert vl.clear_failures(broken_conn) is None
    assert vl.failure_state(broken_conn) == {"count": 0, "last_error": None}
