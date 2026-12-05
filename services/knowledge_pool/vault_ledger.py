"""Ledger of vault notes Hermes wrote + vault write-failure counter.

All functions take a psycopg2 connection, commit their own writes, roll back on
error, log, and return a safe default - they never raise.
"""
import logging
import re

logger = logging.getLogger(__name__)

# Embedded (the Hermes image does not ship db/); db/ddl/staging/vault_notes.sql mirrors it.
DDL = """
CREATE TABLE IF NOT EXISTS staging.vault_notes (
    path          TEXT PRIMARY KEY,
    doc_id        BIGINT NULL,
    channel       TEXT,
    origin        TEXT,
    sender        TEXT,
    etag          TEXT,
    summary_state TEXT CHECK (summary_state IN ('done','pending')),
    written_at    TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_vault_notes_doc_id ON staging.vault_notes (doc_id);
"""
_FAIL_COUNT_KEY = "vault_write_failures"
_FAIL_ERR_KEY = "vault_write_last_error"
_AUTH_FLAG_KEY = "vault_auth_alerted"
_AUTH_MARKERS = ("401", "invalid_grant", "token")
# Vault note paths quoted in failure messages (areas: sources/, daily/, hermes/...)
_NOTE_PATH_RE = re.compile(r"\b(?:sources|daily|hermes)/[^\s()]*")
AUTH_ALERT_TEXT = "知识库写入失败（OneDrive 授权过期）— 运行 scripts/reauth_onedrive_hermes.py"

_UPSERT_SETTING = (
    "INSERT INTO hermes_settings (key, value, updated_at) VALUES (%s,%s,NOW()) "
    "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW()"
)


_BUMP_SQL = (
    "INSERT INTO hermes_settings (key, value, updated_at) VALUES ('vault_write_failures','1',NOW()) "
    "ON CONFLICT (key) DO UPDATE SET "
    "value=(COALESCE(NULLIF(hermes_settings.value,''),'0')::int+1)::text, updated_at=NOW() "
    "RETURNING value"
)


def _rollback(conn) -> None:
    try:
        conn.rollback()
    except Exception:
        pass


def _exec(conn, sql, params=None, fetch=False, write=False):
    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        rows = cur.fetchall() if fetch else None
    finally:
        try:
            cur.close()
        except Exception:
            pass
    if write:
        conn.commit()
    elif fetch:
        _rollback(conn)  # end the read transaction: no idle-in-transaction sessions
    return rows


def ensure_table(conn) -> None:
    try:
        _exec(conn, DDL, write=True)
    except Exception as e:
        logger.warning("vault_ledger.ensure_table failed: %s", e)
        _rollback(conn)


def record(conn, path, doc_id, channel, origin, sender, etag, summary_state) -> bool:
    """Upsert a ledger row; True once committed, False on any error. written_at keeps its first value."""
    try:
        _exec(
            conn,
            "INSERT INTO staging.vault_notes "
            "(path, doc_id, channel, origin, sender, etag, summary_state, written_at) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,NOW()) "
            "ON CONFLICT (path) DO UPDATE SET doc_id=EXCLUDED.doc_id, channel=EXCLUDED.channel, "
            "origin=EXCLUDED.origin, sender=EXCLUDED.sender, etag=EXCLUDED.etag, "
            "summary_state=EXCLUDED.summary_state",
            (path, doc_id, channel, origin, sender, etag, summary_state),
            write=True,
        )
        return True
    except Exception as e:
        logger.warning("vault_ledger.record failed for %s: %s", path, e)
        _rollback(conn)
        return False


def noted_doc_ids(conn, doc_ids) -> set:
    if not doc_ids:
        return set()
    try:
        rows = _exec(conn, "SELECT doc_id FROM staging.vault_notes WHERE doc_id = ANY(%s)",
                     (list(doc_ids),), fetch=True)
        return {r[0] for r in rows}
    except Exception as e:
        logger.warning("vault_ledger.noted_doc_ids failed: %s", e)
        _rollback(conn)
        return set()


def pending_summaries(conn, limit: int) -> list:
    try:
        rows = _exec(
            conn,
            "SELECT path, doc_id FROM staging.vault_notes "
            "WHERE summary_state = 'pending' AND doc_id IS NOT NULL "
            "ORDER BY written_at ASC LIMIT %s",
            (limit,), fetch=True)
        return [{"path": r[0], "doc_id": r[1]} for r in rows]
    except Exception as e:
        logger.warning("vault_ledger.pending_summaries failed: %s", e)
        _rollback(conn)
        return []


def get_setting(conn, key):
    try:
        rows = _exec(conn, "SELECT value FROM hermes_settings WHERE key = %s", (key,), fetch=True)
        return rows[0][0] if rows else None
    except Exception as e:
        logger.warning("vault_ledger.get_setting(%s) failed: %s", key, e)
        _rollback(conn)
        return None


def set_setting(conn, key, value) -> None:
    try:
        _exec(conn, _UPSERT_SETTING, (key, value), write=True)
    except Exception as e:
        logger.warning("vault_ledger.set_setting(%s) failed: %s", key, e)
        _rollback(conn)


def _count(conn) -> int:
    try:
        return int(get_setting(conn, _FAIL_COUNT_KEY) or 0)
    except (TypeError, ValueError):
        return 0


def bump_failure(conn, error: str) -> int:
    try:
        cur = conn.cursor()
        try:
            cur.execute(_BUMP_SQL)
            row = cur.fetchone()
            cur.execute(_UPSERT_SETTING, (_FAIL_ERR_KEY, (error or "")[:300]))
        finally:
            try:
                cur.close()
            except Exception:
                pass
        conn.commit()
        return int(row[0])
    except Exception as e:
        logger.warning("vault_ledger.bump_failure failed: %s", e)
        _rollback(conn)
        return 0


def clear_failures(conn) -> None:
    try:
        _exec(conn, _UPSERT_SETTING, (_FAIL_COUNT_KEY, "0"))
        _exec(conn, _UPSERT_SETTING, (_FAIL_ERR_KEY, ""))
        _exec(conn, _UPSERT_SETTING, (_AUTH_FLAG_KEY, ""))  # re-arm the auth alert
        conn.commit()
    except Exception as e:
        logger.warning("vault_ledger.clear_failures failed: %s", e)
        _rollback(conn)


def failure_state(conn) -> dict:
    last = get_setting(conn, _FAIL_ERR_KEY)
    return {"count": _count(conn), "last_error": last or None}


def is_auth_error(error) -> bool:
    """Auth markers are matched against the error text only: vault note paths (also inside
    Graph URLs, e.g. .../knowledge/sources/.../token-economics-1.md) are stripped first."""
    err = _NOTE_PATH_RE.sub("", error or "").lower()
    return any(m in err for m in _AUTH_MARKERS)


def maybe_alert_auth(conn, send) -> bool:
    """Send AUTH_ALERT_TEXT via send(text) once per outage: failures > 0, the last
    error looks like a Graph auth failure, and the `vault_auth_alerted` flag is unset.
    Sets the flag after a successful send; clear_failures re-arms it. Never raises."""
    if send is None:
        return False
    try:
        state = failure_state(conn)
        if state["count"] <= 0 or not is_auth_error(state["last_error"]):
            return False
        if get_setting(conn, _AUTH_FLAG_KEY):
            return False
        send(AUTH_ALERT_TEXT)
        set_setting(conn, _AUTH_FLAG_KEY, "1")
        return True
    except Exception as e:
        logger.warning("vault_ledger.maybe_alert_auth failed: %s", e)
        _rollback(conn)
        return False
